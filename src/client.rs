//! Blocking wrappers around the async `hdfs-native` client.
//!
//! DuckDB calls into the extension from its own threads and expects an answer
//! before the call returns, so each handle pairs an async object with the Tokio
//! runtime that drives it. All handles share one process-wide runtime (see
//! [`shared_runtime`]): clients are created per NameNode and again on every
//! reconnect, and a runtime each would multiply threads for no benefit. Handles
//! still hold an `Arc` to it, so an object whose `Drop` needs the runtime (a
//! writer releasing its file lease) can never outlive it.

use std::future::Future;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures::stream::{FuturesUnordered, StreamExt as _};
use hdfs_native::client::FileStatus;
use hdfs_native::file::{FileReader, FileWriter};
use hdfs_native::{Client, ClientBuilder, HdfsError, WriteOptions};
use tokio::runtime::Runtime;
use tokio::sync::mpsc;

use crate::glob::{self, GlobPlan, Pos};

/// The kinds of failure callers act on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    NotFound,
    Permission,
    /// Connect, RPC or SASL failure: the client may be stale.
    Connection,
    Other,
}

impl From<&HdfsError> for ErrorKind {
    fn from(err: &HdfsError) -> Self {
        match err {
            HdfsError::FileNotFound(_) => Self::NotFound,
            HdfsError::RPCError(class, _) | HdfsError::FatalRPCError(class, _) => {
                Self::from_java_class(class)
            }
            HdfsError::SASLError(_)
            | HdfsError::GSSAPIError(..)
            | HdfsError::NoSASLMechanism
            | HdfsError::DataTransferError(_)
            | HdfsError::BlocksNotFound(_) => Self::Connection,
            HdfsError::IOError(io) => Self::from_io(io.kind()),
            _ => Self::Other,
        }
    }
}

impl ErrorKind {
    /// Classify a server-side exception by its Java class name.
    fn from_java_class(class: &str) -> Self {
        let is = |name| class.contains(name);
        if is("AccessControlException") || is("SecurityException") {
            Self::Permission
        } else if is("FileNotFoundException") {
            Self::NotFound
        } else if is("StandbyException") || is("RetriableException") {
            Self::Connection
        } else {
            Self::Other
        }
    }

    fn from_io(kind: std::io::ErrorKind) -> Self {
        use std::io::ErrorKind as Io;
        match kind {
            Io::NotFound => Self::NotFound,
            Io::PermissionDenied => Self::Permission,
            Io::ConnectionRefused
            | Io::ConnectionReset
            | Io::ConnectionAborted
            | Io::NotConnected
            | Io::BrokenPipe
            | Io::TimedOut
            | Io::UnexpectedEof => Self::Connection,
            _ => Self::Other,
        }
    }
}

/// The process-wide Tokio runtime that drives all HDFS IO. Created on first
/// use and kept alive for the life of the process. A failure to start it is
/// returned rather than cached, so a later connect can try again.
fn shared_runtime() -> Result<Arc<Runtime>, HdfsError> {
    static RUNTIME: Mutex<Option<Arc<Runtime>>> = Mutex::new(None);
    // A poisoning panic can only have happened before the slot was written.
    let mut slot = RUNTIME.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(rt) = slot.as_ref() {
        return Ok(Arc::clone(rt));
    }
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_name("hdfs-io")
        .build()
        .map_err(|e| {
            HdfsError::IOError(std::io::Error::new(
                e.kind(),
                format!("failed to start IO runtime: {e}"),
            ))
        })?;
    let rt = Arc::new(rt);
    *slot = Some(Arc::clone(&rt));
    Ok(rt)
}

/// An HDFS client plus the shared Tokio runtime its operations run on.
pub struct HdfsClient {
    inner: Client,
    rt: Arc<Runtime>,
}

impl HdfsClient {
    /// Connect to the NameNode at `url` (`hdfs://namenode:8020`), or to the
    /// configured default file system. Config directory and user come from the
    /// Hadoop environment (`HADOOP_CONF_DIR`, `HADOOP_USER_NAME`, ...).
    pub fn connect(url: Option<&str>) -> Result<Self, HdfsError> {
        let rt = shared_runtime()?;
        // A plain `build()` would lazily create a second, hidden runtime.
        let mut builder = ClientBuilder::new().with_io_runtime(rt.handle().clone());
        if let Some(url) = url {
            builder = builder.with_url(url);
        }
        Ok(Self {
            inner: builder.build()?,
            rt,
        })
    }

    fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.rt.block_on(future)
    }

    /// Metadata for a single path.
    pub fn stat(&self, path: &str) -> Result<FileStatus, HdfsError> {
        self.block_on(self.inner.get_file_info(path))
    }

    /// Open `path` for reading.
    pub fn open(&self, path: &str) -> Result<HdfsReader, HdfsError> {
        let inner = self.block_on(self.inner.read(path))?;
        Ok(HdfsReader {
            inner,
            rt: Arc::clone(&self.rt),
        })
    }

    /// Create a file for writing. `overwrite` controls whether an existing
    /// file is replaced; missing parent directories are always created.
    pub fn create(&self, path: &str, overwrite: bool) -> Result<HdfsWriter, HdfsError> {
        let opts = WriteOptions::default()
            .overwrite(overwrite)
            .create_parent(true);
        let inner = self.block_on(self.inner.create(path, opts))?;
        Ok(HdfsWriter {
            inner,
            rt: Arc::clone(&self.rt),
        })
    }

    /// The children of directory `path`, or `path` itself if it is a file.
    /// Unless `include_hidden`, children named with a leading `.` or `_` are
    /// left out; `path` itself was named explicitly and is always kept.
    pub fn list(&self, path: &str, include_hidden: bool) -> Result<Vec<FileStatus>, HdfsError> {
        let mut children = self.block_on(self.inner.list_status(path, false))?;
        if !include_hidden {
            children.retain(|c| c.path == path || !glob::is_hidden(glob::file_name(&c.path)));
        }
        Ok(children)
    }

    /// Stream the entries matching `pattern` (see [`crate::glob`] for the
    /// syntax and the hidden-entry rules), files and directories alike. Fails
    /// only on an invalid pattern; one that matches nothing yields an empty
    /// stream.
    pub fn glob(&self, pattern: &str, options: WalkOptions) -> Result<ListStream, HdfsError> {
        let plan = GlobPlan::parse(pattern, options.include_hidden)?;
        let (tx, rx) = mpsc::channel(LIST_STREAM_BUFFER);
        let task = self
            .rt
            .spawn(glob_walk(self.inner.clone(), plan, options, tx));
        Ok(ListStream {
            rx,
            task: Some(task),
            rt: Arc::clone(&self.rt),
            pending_error: None,
        })
    }

    /// Create directory `path` (and any missing parents) with mode 0o755.
    pub fn mkdirs(&self, path: &str) -> Result<(), HdfsError> {
        self.block_on(self.inner.mkdirs(path, 0o755, true))
    }

    /// Delete `path`. `recursive` must be true to remove a non-empty directory.
    pub fn delete(&self, path: &str, recursive: bool) -> Result<(), HdfsError> {
        match self.block_on(self.inner.delete(path, recursive))? {
            true => Ok(()),
            // The server deleted nothing because nothing was there.
            false => Err(HdfsError::FileNotFound(path.to_owned())),
        }
    }

    /// Rename `src` to `dst`, replacing an existing file.
    pub fn rename(&self, src: &str, dst: &str) -> Result<(), HdfsError> {
        self.block_on(self.inner.rename(src, dst, true))
    }
}

/// An open file reader; see [`HdfsClient`] for the runtime coupling.
pub struct HdfsReader {
    inner: FileReader,
    rt: Arc<Runtime>,
}

impl HdfsReader {
    /// Total file length (cached on the reader, no RPC).
    pub fn file_length(&self) -> usize {
        self.inner.file_length()
    }

    /// Read exactly `buf.len()` bytes starting at `offset`. The caller must
    /// ensure the range lies within the file.
    pub fn read_at(&self, buf: &mut [u8], offset: usize) -> Result<(), HdfsError> {
        self.rt.block_on(self.inner.read_range_buf(buf, offset))
    }
}

/// An open file writer; see [`HdfsClient`] for the runtime coupling.
pub struct HdfsWriter {
    inner: FileWriter,
    rt: Arc<Runtime>,
}

impl HdfsWriter {
    /// Append `data` to the file. `write_bytes` loops until the whole buffer
    /// is written (or errors), so a success is always a full write.
    pub fn write(&mut self, data: &[u8]) -> Result<(), HdfsError> {
        self.rt
            .block_on(self.inner.write_bytes(Bytes::copy_from_slice(data)))
            .map(|_| ())
    }

    /// Flush and close the file, consuming the writer.
    pub fn close(self) -> Result<(), HdfsError> {
        let HdfsWriter { mut inner, rt } = self;
        rt.block_on(inner.close())
    }
}

// --- streaming listing -------------------------------------------------------

/// Entries buffered between the walker task and the consumer before
/// backpressure pauses the walk.
const LIST_STREAM_BUFFER: usize = 8192;

#[derive(Clone, Copy)]
pub struct WalkOptions {
    /// Bound on concurrent listing requests; 0 counts as 1.
    pub max_parallelism: usize,
    /// Prune subtrees whose listing fails with a permission error instead of
    /// failing the walk. Only applies below the pattern's literal root: an
    /// error there always surfaces, so a misconfigured principal can't
    /// masquerade as an empty result. All other error classes (connection,
    /// SASL, IO) always fail the walk.
    pub skip_permission_errors: bool,
    /// Return entries whose name starts with `.` or `_` (Hadoop's hidden
    /// convention). When false, hidden entries are neither returned nor
    /// descended into, except where a glob component names them explicitly
    /// (see [`crate::glob`]).
    pub include_hidden: bool,
}

/// The matches of a running glob.
///
/// A background task on the client's runtime walks the tree and feeds entries
/// through a bounded channel; [`ListStream::next_batch`] drains it in
/// batches. Entries arrive in completion order (the walk schedules
/// depth-first, but parallel RPCs finish out of order), so no path order is
/// guaranteed.
pub struct ListStream {
    rx: mpsc::Receiver<Result<FileStatus, HdfsError>>,
    /// Taken (awaited) once the channel closes, to distinguish a completed
    /// walk from a panicked one.
    task: Option<tokio::task::JoinHandle<()>>,
    rt: Arc<Runtime>,
    /// An error received mid-batch; surfaced on the following `next_batch`.
    pending_error: Option<HdfsError>,
}

impl Drop for ListStream {
    fn drop(&mut self) {
        // Cancel an unfinished walk promptly instead of letting it fill the
        // channel and stall until the runtime dies.
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

impl ListStream {
    /// Fetch the next batch of entries (at most `max_entries`, clamped to at
    /// least 1), blocking until one is available. An empty batch means the
    /// listing is exhausted.
    pub fn next_batch(&mut self, max_entries: usize) -> Result<Vec<FileStatus>, HdfsError> {
        if let Some(e) = self.pending_error.take() {
            return Err(e);
        }
        let first = match self.rt.block_on(self.rx.recv()) {
            Some(Ok(entry)) => entry,
            Some(Err(e)) => return Err(e),
            None => {
                // Channel closed: the walk finished — or its task died without
                // reporting, which must not masquerade as a clean end of
                // stream.
                if let Some(task) = self.task.take()
                    && let Err(e) = self.rt.block_on(task)
                {
                    return Err(HdfsError::IOError(std::io::Error::other(format!(
                        "walker task died: {e}"
                    ))));
                }
                return Ok(Vec::new());
            }
        };
        let mut batch = vec![first];
        while batch.len() < max_entries.max(1) {
            match self.rx.try_recv() {
                Ok(Ok(entry)) => batch.push(entry),
                Ok(Err(e)) => {
                    // Hand out what we have; surface the error on the next call.
                    self.pending_error = Some(e);
                    break;
                }
                Err(_) => break, // channel empty or closed: the batch is done
            }
        }
        Ok(batch)
    }
}

/// Walk the tree from `plan`'s literal root, sending every entry matching the
/// glob over `tx`. Directories are listed from a flat LIFO work stack (not by
/// recursion, so poll depth stays constant) with up to `max_parallelism`
/// listing RPCs in flight. LIFO keeps the gap between listing a parent and
/// listing its children small, which shrinks the window for a concurrent delete
/// (Spark removing `_temporary`) to strand queued children, and bounds the stack
/// by depth x fan-out. Sending blocks once the channel is full, pausing the walk
/// until the consumer catches up. Each queued directory carries its NFA states,
/// and [`GlobPlan::step`] prunes descent to directories that can still match
/// (and applies the hidden-entry rules). Missing paths are pruned
/// silently (a glob matching nothing is not an error), and so — with
/// `skip_permission_errors`, below the pattern's literal root — are
/// directories the caller may not list; any other error is forwarded and ends
/// the walk.
async fn glob_walk(
    client: Client,
    plan: GlobPlan,
    options: WalkOptions,
    tx: mpsc::Sender<Result<FileStatus, HdfsError>>,
) {
    let client = &client;
    // An all-literal pattern (or brace alternative) matches the root itself.
    if plan.emit_root() {
        match client.get_file_info(plan.root()).await {
            Ok(status) => {
                if tx.send(Ok(status)).await.is_err() {
                    return;
                }
            }
            Err(HdfsError::FileNotFound(_)) => {}
            Err(e) => {
                let _ = tx.send(Err(e)).await;
                return;
            }
        }
    }
    let mut pending: Vec<(String, Vec<Pos>, bool)> = Vec::new();
    if !plan.initial().is_empty() {
        pending.push((plan.root().to_string(), plan.initial().to_vec(), true));
    }
    let mut in_flight = FuturesUnordered::new();
    loop {
        while in_flight.len() < options.max_parallelism.max(1) {
            match pending.pop() {
                Some((path, states, is_root)) => in_flight.push(async move {
                    let listing = client.list_status(&path, false).await;
                    (path, states, is_root, listing)
                }),
                None => break,
            }
        }
        match in_flight.next().await {
            Some((path, states, _, Ok(children))) => {
                for child in children {
                    // Listing a file returns the file itself; it has no
                    // children to match.
                    if child.path == path {
                        continue;
                    }
                    let name = glob::file_name(&child.path);
                    let step = plan.step(&states, name, child.isdir);
                    if child.isdir && !step.next.is_empty() {
                        pending.push((child.path.clone(), step.next, false));
                    }
                    if step.emit && tx.send(Ok(child)).await.is_err() {
                        return; // consumer dropped the stream
                    }
                }
            }
            // The root (or, in a race, a directory found earlier) is gone:
            // that's zero matches down this branch, not an error.
            Some((_, _, _, Err(HdfsError::FileNotFound(_)))) => {}
            // A forbidden directory below the root: zero matches down this
            // branch when the caller opted in; the root stays strict.
            Some((_, _, false, Err(ref e)))
                if options.skip_permission_errors
                    && ErrorKind::from(e) == ErrorKind::Permission => {}
            Some((_, _, _, Err(e))) => {
                let _ = tx.send(Err(e)).await;
                return;
            }
            None => return, // queue drained and nothing in flight: walk complete
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn runtime_is_process_wide() {
        let a = shared_runtime().unwrap();
        let b = shared_runtime().unwrap();
        assert!(Arc::ptr_eq(&a, &b));
    }

    #[test]
    fn server_exceptions_are_classified() {
        for (class, kind) in [
            (
                "org.apache.hadoop.security.AccessControlException",
                ErrorKind::Permission,
            ),
            ("java.io.FileNotFoundException", ErrorKind::NotFound),
            (
                "org.apache.hadoop.ipc.StandbyException",
                ErrorKind::Connection,
            ),
            ("java.io.IOException", ErrorKind::Other),
        ] {
            let err = HdfsError::RPCError(class.into(), String::new());
            assert_eq!(ErrorKind::from(&err), kind, "{class}");
        }
    }
}
