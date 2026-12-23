//! The `hdfs_*` settings that control directory walks.

use duckdb_neo::{
    DuckDBType, FromValue, Result, ToValue,
    connection::Context,
    custom_option::{CustomOptionBuilder, CustomOptionCallbacks, CustomOptionUpdateInput},
    extension::Extension,
    value::Value,
};

use crate::client::WalkOptions;

const LIST_PARALLELISM: &str = "hdfs_list_parallelism";
const SKIP_PERMISSION_ERRORS: &str = "hdfs_skip_permission_errors";
const INCLUDE_HIDDEN: &str = "hdfs_include_hidden";

const DEFAULT_LIST_PARALLELISM: u64 = 16;

/// Stores whatever is set; DuckDB has already cast it to the setting's type.
struct Accept;

impl CustomOptionCallbacks for Accept {
    fn update(&self, _context: &Context, input: CustomOptionUpdateInput<'_>) -> Result<Value> {
        input.value()
    }
}

pub fn register(extension: &Extension) -> Result<()> {
    option(
        extension,
        LIST_PARALLELISM,
        "Maximum number of concurrent HDFS directory-listing RPCs used by globs that walk more than one directory \
         (e.g. hdfs_ls('/path/**')); 1 disables parallelism",
        DEFAULT_LIST_PARALLELISM,
    )?;
    option(
        extension,
        SKIP_PERMISSION_ERRORS,
        "Prune subtrees whose listing fails with a permission error during HDFS globs instead of failing the query; \
         an error on the glob root itself still fails",
        false,
    )?;
    option(
        extension,
        INCLUDE_HIDDEN,
        "Return hidden HDFS entries (names starting with '_' or '.', e.g. _temporary, _SUCCESS) from listings, globs \
         and scans; by default they are excluded unless a glob component names them explicitly (e.g. '_*')",
        false,
    )
}

fn option<T: DuckDBType + ToValue>(
    extension: &Extension,
    name: &str,
    description: &str,
    default: T,
) -> Result<()> {
    CustomOptionBuilder::new(name, description, T::logical_type(extension)?, Accept)
        .default_value(default.value(extension)?)
        .register(extension)
}

/// The walk settings in effect for the query `context` belongs to, or the
/// defaults when no query performs the walk.
pub fn walk_options(context: Option<&Context>) -> Result<WalkOptions> {
    Ok(WalkOptions {
        max_parallelism: get(context, LIST_PARALLELISM)?.unwrap_or(DEFAULT_LIST_PARALLELISM)
            as usize,
        skip_permission_errors: get(context, SKIP_PERMISSION_ERRORS)?.unwrap_or(false),
        include_hidden: get(context, INCLUDE_HIDDEN)?.unwrap_or(false),
    })
}

fn get<T: FromValue>(context: Option<&Context>, name: &str) -> Result<Option<T>> {
    let Some(context) = context else {
        return Ok(None);
    };
    context.config()?.get_value(name)?.0.get()
}
