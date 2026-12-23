//! DuckDB extension that adds an `hdfs://` file system, written against
//! DuckDB's V2 C API.
//!
//! * [`client`] and [`glob`]: blocking access to one HDFS cluster over the
//!   async `hdfs-native` client, and glob matching for directory walks.
//! * [`hdfs`]: the same operations addressed by URL, with connection reuse and
//!   reconnects. Knows nothing about DuckDB beyond its error type.
//! * [`vfs`]: the only `unsafe` code, a safe trait over the C API's virtual
//!   file system. `duckdb-neo` does not wrap that part of the API yet; once it
//!   does, this module goes away.
//! * [`file_system`], [`functions`], [`settings`]: what DuckDB sees.

pub mod client;
mod file_system;
mod functions;
mod glob;
mod hdfs;
mod settings;
mod vfs;

use std::sync::Arc;

use duckdb_neo::{Result, duckdb_entrypoint_c_api_v2, extension::Extension};

#[duckdb_entrypoint_c_api_v2(extension_name = "hdfs", api_version = "v2.1.0")]
fn entrypoint(extension: &Extension) -> Result<()> {
    let hdfs = Arc::new(hdfs::Hdfs::default());
    settings::register(extension)?;
    vfs::register(extension, "hdfs", hdfs::SCHEME, Arc::clone(&hdfs))?;
    functions::register(extension, hdfs)
}
