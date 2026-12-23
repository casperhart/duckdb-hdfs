//! [`Hdfs`] as a DuckDB file system.

use std::fmt::Display;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use duckdb_neo::{Error, Result, connection::Context};

use crate::client::{HdfsReader, HdfsWriter};
use crate::hdfs::{Entry, Hdfs, io_error, lock};
use crate::settings;
use crate::vfs::{File, FileSystem, FileType, Listing, Metadata, OpenMode};

/// An open file, with its URL for error messages.
pub struct HdfsFile {
    url: String,
    handle: Handle,
}

#[expect(
    clippy::large_enum_variant,
    reason = "one per open file, and already on the heap"
)]
enum Handle {
    Reader(HdfsReader),
    Writer {
        /// `None` once closed or aborted.
        writer: Mutex<Option<HdfsWriter>>,
        written: AtomicU64,
    },
}

impl HdfsFile {
    fn error(&self, action: &str, cause: impl Display) -> Error {
        io_error(format!(
            "Failed to {action} HDFS file '{}': {cause}",
            self.url
        ))
    }
}

impl File for HdfsFile {
    fn size(&self) -> u64 {
        match &self.handle {
            Handle::Reader(reader) => reader.file_length() as u64,
            Handle::Writer { written, .. } => written.load(Ordering::Acquire),
        }
    }

    /// HDFS files are append-only.
    fn is_seekable(&self) -> bool {
        matches!(self.handle, Handle::Reader(_))
    }

    fn read_at(&self, buffer: &mut [u8], offset: u64) -> Result<usize> {
        let Handle::Reader(reader) = &self.handle else {
            return Err(self.error("read", "not opened for reading"));
        };
        let remaining = self.size().saturating_sub(offset);
        let len = buffer
            .len()
            .min(usize::try_from(remaining).unwrap_or(usize::MAX));
        if len > 0 {
            reader
                .read_at(&mut buffer[..len], offset as usize)
                .map_err(|e| self.error("read", format_args!("at offset {offset}: {e}")))?;
        }
        Ok(len)
    }

    fn append(&self, data: &[u8]) -> Result<()> {
        let Handle::Writer { writer, written } = &self.handle else {
            return Err(self.error("write", "not opened for writing"));
        };
        lock(writer)
            .as_mut()
            .ok_or_else(|| self.error("write", "already closed"))?
            .write(data)
            .map_err(|e| self.error("write", e))?;
        written.fetch_add(data.len() as u64, Ordering::Release);
        Ok(())
    }

    fn close(&self) -> Result<()> {
        let Handle::Writer { writer, .. } = &self.handle else {
            return Ok(());
        };
        match lock(writer).take() {
            Some(writer) => writer.close().map_err(|e| self.error("close", e)),
            None => Ok(()),
        }
    }
}

impl From<&Entry> for Metadata {
    fn from(entry: &Entry) -> Self {
        Self {
            file_type: if entry.is_dir {
                FileType::Directory
            } else {
                FileType::Regular
            },
            size: entry.size as u64,
            modified_us: Some(entry.modified_us),
        }
    }
}

impl FileSystem for Hdfs {
    type File = HdfsFile;

    fn open(&self, path: &str, mode: OpenMode) -> Result<HdfsFile> {
        let handle = match mode {
            OpenMode::Read => Handle::Reader(Hdfs::open(self, path)?),
            OpenMode::Write { overwrite } => Handle::Writer {
                writer: Mutex::new(Some(self.create(path, overwrite)?)),
                written: AtomicU64::new(0),
            },
        };
        Ok(HdfsFile {
            url: path.to_owned(),
            handle,
        })
    }

    /// The path is visible from the moment it is created, so a partial file has
    /// to be deleted: anyone reading it would take it for a complete one.
    fn abort(&self, file: &HdfsFile) -> Result<()> {
        let Handle::Writer { writer, .. } = &file.handle else {
            return Ok(());
        };
        match lock(writer).take() {
            Some(writer) => {
                drop(writer);
                Hdfs::remove_file(self, &file.url)
            }
            None => Ok(()),
        }
    }

    fn stat(&self, path: &str) -> Result<Option<Metadata>> {
        Ok(self.try_stat(path)?.as_ref().map(Metadata::from))
    }

    /// Hidden entries are always included: DuckDB acts on this listing, for
    /// example to refuse or clear a non-empty `COPY` target, so leaving them
    /// out would hide files from those checks.
    fn list(&self, path: &str, listing: &mut Listing) -> Result<()> {
        for entry in Hdfs::list(self, path, true)? {
            listing.add(entry.name(), &Metadata::from(&entry))?;
        }
        Ok(())
    }

    fn glob(&self, context: Option<&Context>, pattern: &str, listing: &mut Listing) -> Result<()> {
        let mut matches = Hdfs::glob(self, pattern, settings::walk_options(context)?)?;
        loop {
            let batch = matches.next(2048)?;
            if batch.is_empty() {
                return Ok(());
            }
            // Patterns match directories too, which DuckDB would try to read.
            for entry in batch.iter().filter(|e| !e.is_dir) {
                listing.add(&entry.url, &Metadata::from(entry))?;
            }
        }
    }

    fn create_directory(&self, path: &str) -> Result<()> {
        Hdfs::create_directory(self, path)
    }

    fn remove_file(&self, path: &str) -> Result<()> {
        Hdfs::remove_file(self, path)
    }

    fn remove_directory(&self, path: &str) -> Result<()> {
        Hdfs::remove_directory(self, path)
    }

    fn rename(&self, source: &str, target: &str) -> Result<()> {
        Hdfs::rename(self, source, target)
    }
}
