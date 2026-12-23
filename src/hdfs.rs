//! HDFS operations addressed by `hdfs://` URL.
//!
//! One client is kept per NameNode authority and shared by every query. An
//! operation that fails because its connection went stale (NameNode failover,
//! dropped socket, expired ticket) is retried once on a fresh client.

use std::collections::HashMap;
use std::fmt::Display;
use std::sync::{Arc, Mutex, MutexGuard};

use duckdb_neo::error::DuckDBError;
use hdfs_native::HdfsError;
use hdfs_native::client::FileStatus;

use crate::client::{HdfsClient, HdfsReader, HdfsWriter, ListStream, WalkOptions};
use crate::glob;

pub const SCHEME: &str = "hdfs://";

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

#[derive(Debug)]
pub struct Error {
    pub kind: ErrorKind,
    pub message: String,
}

pub type Result<T> = std::result::Result<T, Error>;

impl Error {
    fn new(context: impl Display, err: &HdfsError) -> Self {
        Self {
            kind: err.into(),
            message: format!("{context}: {err}"),
        }
    }

    fn other(message: impl Into<String>) -> Self {
        Self {
            kind: ErrorKind::Other,
            message: message.into(),
        }
    }
}

impl From<Error> for duckdb_neo::Error {
    fn from(err: Error) -> Self {
        Self {
            code: match err.kind {
                ErrorKind::NotFound => DuckDBError::IoFileNotFound,
                _ => DuckDBError::IoGeneral,
            },
            message: err.message,
        }
    }
}

/// A URL split into the NameNode and the path on it.
#[derive(Debug, PartialEq)]
struct Location<'a> {
    /// `hdfs://host:port`, or `None` for the configured default file system.
    authority: Option<&'a str>,
    path: &'a str,
}

impl<'a> Location<'a> {
    /// Anything without the scheme is a bare path on the default file system.
    fn parse(url: &'a str) -> Self {
        let Some(rest) = url.strip_prefix(SCHEME) else {
            return Self {
                authority: None,
                path: url,
            };
        };
        match rest.find('/') {
            None => Self {
                authority: Some(url),
                path: "/",
            },
            Some(0) => Self {
                authority: None,
                path: rest,
            },
            Some(slash) => {
                let (authority, path) = url.split_at(SCHEME.len() + slash);
                Self {
                    authority: Some(authority),
                    path,
                }
            }
        }
    }
}

/// Metadata for one path, with its URL restored.
pub struct Entry {
    pub url: String,
    pub is_dir: bool,
    pub size: i64,
    pub owner: String,
    pub group: String,
    pub permission: u16,
    /// Files only.
    pub replication: Option<i32>,
    /// Files only.
    pub block_size: Option<i64>,
    pub modified_ms: i64,
    pub accessed_ms: i64,
}

impl Entry {
    fn new(authority: Option<&str>, status: FileStatus) -> Self {
        let prefix = authority.unwrap_or(SCHEME);
        let separator = if status.path.starts_with('/') {
            ""
        } else {
            "/"
        };
        // The NameNode reports 0 rather than nothing for directories.
        let is_file = !status.isdir;
        Self {
            url: format!("{prefix}{separator}{}", status.path),
            is_dir: status.isdir,
            size: status.length as i64,
            owner: status.owner,
            group: status.group,
            permission: status.permission,
            replication: status.replication.filter(|_| is_file).map(|r| r as i32),
            block_size: status.blocksize.filter(|_| is_file).map(|b| b as i64),
            modified_ms: status.modification_time as i64,
            accessed_ms: status.access_time as i64,
        }
    }

    pub fn name(&self) -> &str {
        glob::file_name(&self.url)
    }
}

/// A reconnectable client for one authority, connected on first use.
struct Connection {
    authority: Option<String>,
    client: Mutex<Option<Arc<HdfsClient>>>,
}

impl Connection {
    fn client(&self) -> Result<Arc<HdfsClient>> {
        let mut slot = lock(&self.client);
        if let Some(client) = slot.as_ref() {
            return Ok(Arc::clone(client));
        }
        let authority = self.authority.as_deref();
        let client = HdfsClient::connect(authority).map_err(|e| {
            let name = authority.unwrap_or("default fs");
            Error::new(format!("Failed to connect to HDFS ({name})"), &e)
        })?;
        Ok(Arc::clone(slot.insert(Arc::new(client))))
    }

    /// Drop `stale`, unless another thread already replaced it.
    fn invalidate(&self, stale: &Arc<HdfsClient>) {
        let mut slot = lock(&self.client);
        if slot.as_ref().is_some_and(|c| Arc::ptr_eq(c, stale)) {
            *slot = None;
        }
    }

    fn run<T>(
        &self,
        context: impl Display,
        op: impl Fn(&HdfsClient) -> std::result::Result<T, HdfsError>,
    ) -> Result<T> {
        let mut retried = false;
        loop {
            let client = self.client()?;
            match op(&client) {
                Ok(value) => return Ok(value),
                Err(e) if !retried && ErrorKind::from(&e) == ErrorKind::Connection => {
                    retried = true;
                    self.invalidate(&client);
                }
                Err(e) => return Err(Error::new(context, &e)),
            }
        }
    }
}

/// Recover from poisoning: every critical section leaves its value valid.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

#[derive(Default)]
pub struct Hdfs {
    connections: Mutex<HashMap<Option<String>, Arc<Connection>>>,
}

impl Hdfs {
    fn connection(&self, authority: Option<&str>) -> Arc<Connection> {
        let authority = authority.map(str::to_owned);
        let mut connections = lock(&self.connections);
        let connection = connections.entry(authority.clone()).or_insert_with(|| {
            Arc::new(Connection {
                authority,
                client: Mutex::new(None),
            })
        });
        Arc::clone(connection)
    }

    /// Run `op` on the path `url` names; `action` describes it in errors.
    fn run<T>(
        &self,
        action: &str,
        url: &str,
        op: impl Fn(&HdfsClient, &str) -> std::result::Result<T, HdfsError>,
    ) -> Result<T> {
        let location = Location::parse(url);
        self.connection(location.authority)
            .run(format_args!("Failed to {action} '{url}'"), |client| {
                op(client, location.path)
            })
    }

    pub fn open(&self, url: &str) -> Result<HdfsReader> {
        self.run("open HDFS file for reading", url, HdfsClient::open)
    }

    pub fn create(&self, url: &str, overwrite: bool) -> Result<HdfsWriter> {
        self.run("open HDFS file for writing", url, |client, path| {
            client.create(path, overwrite)
        })
    }

    pub fn stat(&self, url: &str) -> Result<Entry> {
        let status = self.run("stat HDFS path", url, HdfsClient::stat)?;
        Ok(Entry::new(Location::parse(url).authority, status))
    }

    /// Like [`Hdfs::stat`], with `None` for a missing path. Any other failure
    /// is still an error: an unreachable cluster is not a missing file.
    pub fn try_stat(&self, url: &str) -> Result<Option<Entry>> {
        match self.stat(url) {
            Ok(entry) => Ok(Some(entry)),
            Err(e) if e.kind == ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// The children of a directory, or the entry itself for a file.
    pub fn list(&self, url: &str, include_hidden: bool) -> Result<Vec<Entry>> {
        let children = self.run("list HDFS path", url, |client, path| {
            client.list(path, include_hidden)
        })?;
        let authority = Location::parse(url).authority;
        Ok(children
            .into_iter()
            .map(|status| Entry::new(authority, status))
            .collect())
    }

    /// Stream the entries matching a glob, directories included.
    pub fn glob(&self, pattern: &str, options: WalkOptions) -> Result<GlobStream> {
        let connection = self.connection(Location::parse(pattern).authority);
        let (client, stream) = GlobStream::start(&connection, pattern, options)?;
        Ok(GlobStream {
            connection,
            pattern: pattern.to_owned(),
            options,
            client,
            stream,
            can_restart: true,
        })
    }

    pub fn create_directory(&self, url: &str) -> Result<()> {
        self.run("create HDFS directory", url, HdfsClient::mkdirs)
    }

    pub fn remove_file(&self, url: &str) -> Result<()> {
        self.run("remove HDFS file", url, |client, path| {
            client.delete(path, false)
        })
    }

    pub fn remove_directory(&self, url: &str) -> Result<()> {
        self.run("remove HDFS directory", url, |client, path| {
            client.delete(path, true)
        })
    }

    /// Rename `source` to `target`, replacing an existing file.
    pub fn rename(&self, source: &str, target: &str) -> Result<()> {
        let (from, to) = (Location::parse(source), Location::parse(target));
        if from.authority != to.authority {
            return Err(Error::other(format!(
                "Cannot move HDFS files across different NameNodes ('{source}' -> '{target}')"
            )));
        }
        self.connection(from.authority).run(
            format_args!("Failed to move HDFS file '{source}' -> '{target}'"),
            |client| client.rename(from.path, to.path),
        )
    }
}

/// A running glob; see [`Hdfs::glob`].
pub struct GlobStream {
    connection: Arc<Connection>,
    pattern: String,
    options: WalkOptions,
    client: Arc<HdfsClient>,
    stream: ListStream,
    /// A stale connection restarts the walk from its root once, but only
    /// before any entry was handed out: afterwards it would repeat entries.
    can_restart: bool,
}

impl GlobStream {
    fn start(
        connection: &Connection,
        pattern: &str,
        options: WalkOptions,
    ) -> Result<(Arc<HdfsClient>, ListStream)> {
        let client = connection.client()?;
        let stream = client
            .glob(Location::parse(pattern).path, options)
            .map_err(|e| Self::error(pattern, &e))?;
        Ok((client, stream))
    }

    fn error(pattern: &str, err: &HdfsError) -> Error {
        Error::new(format_args!("Failed to glob HDFS pattern '{pattern}'"), err)
    }

    /// The next entries, at most `max`, blocking until one arrives. Empty once
    /// the walk is complete.
    pub fn next(&mut self, max: usize) -> Result<Vec<Entry>> {
        loop {
            match self.stream.next_batch(max) {
                Ok(batch) => {
                    self.can_restart &= batch.is_empty();
                    let authority = self.connection.authority.as_deref();
                    return Ok(batch
                        .into_iter()
                        .map(|status| Entry::new(authority, status))
                        .collect());
                }
                Err(e) if self.can_restart && ErrorKind::from(&e) == ErrorKind::Connection => {
                    self.can_restart = false;
                    self.connection.invalidate(&self.client);
                    (self.client, self.stream) =
                        Self::start(&self.connection, &self.pattern, self.options)?;
                }
                Err(e) => return Err(Self::error(&self.pattern, &e)),
            }
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn urls_split_into_authority_and_path() {
        for (url, authority, path) in [
            ("hdfs://nn:8020/a/b", Some("hdfs://nn:8020"), "/a/b"),
            ("hdfs://nn:8020", Some("hdfs://nn:8020"), "/"),
            ("hdfs:///a/b", None, "/a/b"),
            ("/a/b", None, "/a/b"),
        ] {
            assert_eq!(Location::parse(url), Location { authority, path }, "{url}");
        }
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
