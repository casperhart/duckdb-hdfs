//! [`Hdfs`] as a DuckDB file system.

use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use duckdb_neo::{Error, Result, connection::Context, error::DuckDBError};

use crate::client::{HdfsReader, HdfsWriter};
use crate::hdfs::{Entry, Hdfs};
use crate::settings;
use crate::vfs::{File, FileSystem, FileType, Listing, Metadata, OpenMode};

#[expect(
    clippy::large_enum_variant,
    reason = "one per open file, and already on the heap"
)]
pub enum HdfsFile {
    Reader(HdfsReader),
    Writer {
        /// `None` once closed.
        writer: Mutex<Option<HdfsWriter>>,
        written: AtomicU64,
    },
}

fn io_error(message: impl Into<String>) -> Error {
    Error {
        code: DuckDBError::IoGeneral,
        message: message.into(),
    }
}

impl File for HdfsFile {
    fn size(&self) -> u64 {
        match self {
            Self::Reader(reader) => reader.file_length() as u64,
            Self::Writer { written, .. } => written.load(Ordering::Acquire),
        }
    }

    /// HDFS files are append-only.
    fn is_seekable(&self) -> bool {
        matches!(self, Self::Reader(_))
    }

    fn read_at(&self, buffer: &mut [u8], offset: u64) -> Result<usize> {
        let Self::Reader(reader) = self else {
            return Err(io_error("HDFS file not opened for reading"));
        };
        let remaining = self.size().saturating_sub(offset);
        let len = buffer
            .len()
            .min(usize::try_from(remaining).unwrap_or(usize::MAX));
        if len > 0 {
            reader
                .read_at(&mut buffer[..len], offset as usize)
                .map_err(|e| {
                    io_error(format!("Failed to read HDFS file at offset {offset}: {e}"))
                })?;
        }
        Ok(len)
    }

    fn append(&self, data: &[u8]) -> Result<()> {
        let Self::Writer { writer, written } = self else {
            return Err(io_error("HDFS file not opened for writing"));
        };
        let mut writer = writer.lock().unwrap_or_else(|e| e.into_inner());
        writer
            .as_mut()
            .ok_or_else(|| io_error("HDFS file already closed"))?
            .write(data)
            .map_err(|e| io_error(format!("Failed to write to HDFS file: {e}")))?;
        written.fetch_add(data.len() as u64, Ordering::Release);
        Ok(())
    }

    fn close(&self) -> Result<()> {
        let Self::Writer { writer, .. } = self else {
            return Ok(());
        };
        match writer.lock().unwrap_or_else(|e| e.into_inner()).take() {
            Some(writer) => writer
                .close()
                .map_err(|e| io_error(format!("Failed to close HDFS file: {e}"))),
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
            modified_us: Some(entry.modified_ms * 1000),
        }
    }
}

impl FileSystem for Hdfs {
    type File = HdfsFile;

    fn open(&self, path: &str, mode: OpenMode) -> Result<HdfsFile> {
        Ok(match mode {
            OpenMode::Read => HdfsFile::Reader(Hdfs::open(self, path)?),
            OpenMode::Write { overwrite } => HdfsFile::Writer {
                writer: Mutex::new(Some(self.create(path, overwrite)?)),
                written: AtomicU64::new(0),
            },
        })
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
        Ok(Hdfs::create_directory(self, path)?)
    }

    fn remove_file(&self, path: &str) -> Result<()> {
        Ok(Hdfs::remove_file(self, path)?)
    }

    fn remove_directory(&self, path: &str) -> Result<()> {
        Ok(Hdfs::remove_directory(self, path)?)
    }

    fn rename(&self, source: &str, target: &str) -> Result<()> {
        Ok(Hdfs::rename(self, source, target)?)
    }
}
