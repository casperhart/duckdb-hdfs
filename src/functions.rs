//! The metadata SQL functions: `hdfs_ls`, `hdfs_stat` and `hdfs_exists`.

use std::borrow::Cow;
use std::sync::{Arc, Mutex};

use duckdb_neo::{
    DuckDBType, Error, Result,
    connection::Context,
    data_chunk::{DataChunk, VectorCollection},
    extension::Extension,
    scalar::{ScalarCallbacks, ScalarExecInput, ScalarFunctionBuilder},
    signature::{
        FunctionDocumentationBuilder, FunctionParameter, FunctionParameterKind, SignatureBuilder,
    },
    table_function::{
        TableBindInput, TableExecInput, TableFunctionBuilder, TableFunctionCallbacks,
        TableInitGlobalInput,
    },
    types::TimestampValue,
    vector::{Unknown, Vector, WritableNativeElement},
};

use crate::client::WalkOptions;
use crate::hdfs::{Entry, GlobStream, Hdfs};
use crate::{glob, settings};

const SKIP_PERMISSION_ERRORS: &str = "skip_permission_errors";
const INCLUDE_HIDDEN: &str = "include_hidden";

pub fn register(extension: &Extension, hdfs: Arc<Hdfs>) -> Result<()> {
    let override_setting = |name: &str| -> Result<FunctionParameter> {
        Ok(
            FunctionParameter::with_type(name, bool::logical_type(extension)?)
                .default_value(None::<bool>)
                .kind(FunctionParameterKind::Named),
        )
    };
    TableFunctionBuilder::new(
        "hdfs_ls",
        SignatureBuilder::new()
            .param(FunctionParameter::new::<String>("path"))
            .param(override_setting(SKIP_PERMISSION_ERRORS)?)
            .param(override_setting(INCLUDE_HIDDEN)?)
            .documentation(documentation(
                "List an HDFS directory, or the entries matching a glob pattern, with their metadata",
                "SELECT * FROM hdfs_ls('hdfs://namenode:8020/data/**')",
            )),
        MetadataFunction {
            hdfs: Arc::clone(&hdfs),
            operation: Operation::List,
        },
    )
    .register(extension)?;
    TableFunctionBuilder::new(
        "hdfs_stat",
        SignatureBuilder::new()
            .param(FunctionParameter::new::<String>("path"))
            .documentation(documentation(
                "Metadata of a single HDFS path, as one row",
                "SELECT * FROM hdfs_stat('hdfs://namenode:8020/data')",
            )),
        MetadataFunction {
            hdfs: Arc::clone(&hdfs),
            operation: Operation::Stat,
        },
    )
    .register(extension)?;
    ScalarFunctionBuilder::new(
        "hdfs_exists",
        SignatureBuilder::new()
            .param(FunctionParameter::new::<String>("path"))
            .return_type(bool::logical_type(extension)?)
            .documentation(documentation(
                "Whether an HDFS file or directory exists",
                "SELECT hdfs_exists('hdfs://namenode:8020/data')",
            )),
        Exists(hdfs),
    )
    .register(extension)
}

fn documentation(description: &str, example: &str) -> FunctionDocumentationBuilder {
    FunctionDocumentationBuilder::new()
        .description(description)
        .add_example("Example", example)
        .add_category("hdfs")
}

struct MetadataFunction {
    hdfs: Arc<Hdfs>,
    operation: Operation,
}

#[derive(Clone, Copy)]
enum Operation {
    List,
    Stat,
}

struct Call {
    path: String,
    /// Per-call overrides; `None` falls back to the session's setting.
    skip_permission_errors: Option<bool>,
    include_hidden: Option<bool>,
}

/// A glob streams while it walks. Listing one directory or path is a single
/// request, whose rows are all there at once.
enum Rows {
    Stream(GlobStream),
    Ready(std::vec::IntoIter<Entry>),
}

impl Rows {
    fn next(&mut self, max: usize) -> Result<Vec<Entry>> {
        match self {
            Self::Stream(stream) => Ok(stream.next(max)?),
            Self::Ready(entries) => Ok(entries.take(max).collect()),
        }
    }
}

impl TableFunctionCallbacks for MetadataFunction {
    type BindData = Call;
    type GlobalState = Mutex<Rows>;
    type LocalState = ();

    fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<Call> {
        let varchar = String::logical_type(context)?;
        let bigint = i64::logical_type(context)?;
        let timestamp = TimestampValue::logical_type(context)?;
        for (name, logical_type) in [
            ("path", &varchar),
            ("name", &varchar),
            ("type", &varchar),
            ("size", &bigint),
            ("owner", &varchar),
            ("group", &varchar),
            ("permissions", &varchar),
            ("mode", &u16::logical_type(context)?),
            ("replication", &i32::logical_type(context)?),
            ("block_size", &bigint),
            ("last_modified", &timestamp),
            ("last_accessed", &timestamp),
        ] {
            input.add_result_column(name, logical_type)?;
        }

        let arguments = input.arguments();
        let flag = |name| -> Result<Option<bool>> {
            Ok(match arguments.arg_by_name(name)? {
                Some(argument) => argument.resolved_value::<bool>()?.flatten(),
                None => None,
            })
        };
        Ok(Call {
            path: arguments
                .arg(0)?
                .resolved_value::<String>()?
                .flatten()
                .ok_or_else(|| Error::invalid_input("the HDFS path must be a constant string"))?,
            skip_permission_errors: flag(SKIP_PERMISSION_ERRORS)?,
            include_hidden: flag(INCLUDE_HIDDEN)?,
        })
    }

    fn init_global_state(
        &self,
        context: &Context,
        input: TableInitGlobalInput<'_, Self>,
    ) -> Result<Option<Mutex<Rows>>> {
        let call = input.bind_data()?;
        let rows = match self.operation {
            Operation::Stat => Rows::Ready(vec![self.hdfs.stat(&call.path)?].into_iter()),
            Operation::List => {
                let settings = settings::walk_options(Some(context))?;
                let options = WalkOptions {
                    skip_permission_errors: call
                        .skip_permission_errors
                        .unwrap_or(settings.skip_permission_errors),
                    include_hidden: call.include_hidden.unwrap_or(settings.include_hidden),
                    ..settings
                };
                if glob::is_pattern(&call.path) {
                    Rows::Stream(self.hdfs.glob(&call.path, options)?)
                } else {
                    let entries = self.hdfs.list(&call.path, options.include_hidden)?;
                    Rows::Ready(entries.into_iter())
                }
            }
        };
        Ok(Some(Mutex::new(rows)))
    }

    fn exec(
        &self,
        _context: &Context,
        input: TableExecInput<'_, Self>,
        _local_state: Option<&mut ()>,
        output: &mut DataChunk<'_>,
    ) -> Result<()> {
        let rows = input
            .global_state()?
            .ok_or_else(|| Error::internal("hdfs scan state is missing"))?;
        let entries = rows
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .next(output.capacity()?)?;

        write_text(output, 0, &entries, |e| e.url.as_str().into())?;
        write_text(output, 1, &entries, |e| e.name().into())?;
        write_text(output, 2, &entries, |e| {
            if e.is_dir { "directory" } else { "file" }.into()
        })?;
        write(output, 3, &entries, |e| Some(e.size))?;
        write_text(output, 4, &entries, |e| e.owner.as_str().into())?;
        write_text(output, 5, &entries, |e| e.group.as_str().into())?;
        write_text(output, 6, &entries, |e| {
            permission_string(e.permission).into()
        })?;
        write(output, 7, &entries, |e| Some(e.permission))?;
        write(output, 8, &entries, |e| e.replication)?;
        write(output, 9, &entries, |e| e.block_size)?;
        write(output, 10, &entries, |e| {
            Some(TimestampValue(e.modified_ms * 1000))
        })?;
        write(output, 11, &entries, |e| {
            Some(TimestampValue(e.accessed_ms * 1000))
        })
    }
}

fn write<T: WritableNativeElement<Write = T>>(
    output: &mut DataChunk<'_>,
    column: usize,
    entries: &[Entry],
    value: impl Fn(&Entry) -> Option<T>,
) -> Result<()> {
    let mut vector = output.get_vector_at_mut::<T>(column)?;
    vector.set_size(entries.len())?;
    let mut writer = vector.writer()?;
    for (row, entry) in entries.iter().enumerate() {
        writer.set_option(row, value(entry).as_ref())?;
    }
    Ok(())
}

fn write_text(
    output: &mut DataChunk<'_>,
    column: usize,
    entries: &[Entry],
    value: impl Fn(&Entry) -> Cow<'_, str>,
) -> Result<()> {
    let mut vector = output.get_vector_at_mut::<String>(column)?;
    vector.set_size(entries.len())?;
    let mut writer = vector.writer()?;
    for (row, entry) in entries.iter().enumerate() {
        writer.set(row, &value(entry))?;
    }
    Ok(())
}

/// The permission bits as `rwxr-xr-x`, like `hdfs dfs -ls`.
fn permission_string(mode: u16) -> String {
    (0..9)
        .map(|i| match mode & (0o400 >> i) {
            0 => '-',
            _ => ['r', 'w', 'x'][i % 3],
        })
        .collect()
}

struct Exists(Arc<Hdfs>);

impl ScalarCallbacks for Exists {
    type BindData = ();
    type InitData = ();

    fn exec(
        &self,
        _context: &Context,
        _input: ScalarExecInput<'_, Self>,
        _init_data: Option<&mut ()>,
        vectors: &mut VectorCollection,
        output: Vector<'_, Unknown>,
    ) -> Result<()> {
        let mut output = output.cast::<bool>()?;
        output.set_size(vectors.row_count()?)?;
        let mut writer = output.writer()?;
        let paths = vectors.get_vector_at::<String>(0)?.reader()?;
        for (row, path) in paths.iter().enumerate() {
            match path {
                Some(path) => writer.set(row, &self.0.try_stat(path)?.is_some())?,
                None => writer.set_null(row)?,
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod test {
    use super::permission_string;

    #[test]
    fn permission_bits_read_like_ls() {
        assert_eq!(permission_string(0o755), "rwxr-xr-x");
        assert_eq!(permission_string(0o640), "rw-r-----");
        assert_eq!(permission_string(0o1777), "rwxrwxrwx");
    }
}
