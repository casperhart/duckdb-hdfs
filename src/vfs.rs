//! A safe trait over the virtual file system of DuckDB's V2 C API.
//!
//! Implement [`FileSystem`] and [`File`], then call [`register`]. Everything
//! that touches a raw pointer is in this file: each callback turns the C
//! arguments into Rust ones, calls the trait, and reports an `Err` or a panic
//! through the callback's error handle, so nothing unwinds into DuckDB.

use std::ffi::{c_char, c_void};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr;
use std::sync::Arc;

use duckdb_neo::{
    AsRaw, Error, FromRaw, Result, connection::Context, error::DuckDBError, extension::Extension,
    ffi,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpenMode {
    Read,
    /// Write from the start of a new file. Without `overwrite`, an existing
    /// file is an error.
    Write {
        overwrite: bool,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FileType {
    Regular,
    Directory,
}

#[derive(Clone, Copy, Debug)]
pub struct Metadata {
    pub file_type: FileType,
    pub size: u64,
    /// Microseconds since the epoch. DuckDB caches file contents across
    /// queries only when this is known.
    pub modified_us: Option<i64>,
}

/// An open file. DuckDB reads one file from several threads at once.
pub trait File: Send + Sync + 'static {
    fn size(&self) -> u64;

    /// Whether reads and writes may start anywhere. When false, DuckDB starts
    /// each one where the previous ended.
    fn is_seekable(&self) -> bool;

    /// Read up to `buffer.len()` bytes; 0 means the end of the file.
    fn read_at(&self, buffer: &mut [u8], offset: u64) -> Result<usize>;

    /// Write all of `data` at the end of the file.
    fn append(&self, data: &[u8]) -> Result<()>;

    /// Finish the file and publish what was written.
    fn close(&self) -> Result<()>;
}

/// Report a missing path as [`DuckDBError::IoFileNotFound`], which DuckDB
/// often treats as a normal outcome.
pub trait FileSystem: Send + Sync + 'static {
    type File: File;

    fn open(&self, path: &str, mode: OpenMode) -> Result<Self::File>;

    /// Discard a file whose write failed, instead of closing it.
    fn abort(&self, file: &Self::File) -> Result<()>;

    /// `None` when nothing exists at `path`.
    fn stat(&self, path: &str) -> Result<Option<Metadata>>;

    /// Add the entries of a directory by name.
    fn list(&self, path: &str, listing: &mut Listing) -> Result<()>;

    /// Add the full path of every file matching `pattern`, which may also be
    /// the plain path of one file. `context` is the query's, if there is one.
    fn glob(&self, context: Option<&Context>, pattern: &str, listing: &mut Listing) -> Result<()>;

    /// Create a directory and its parents; an existing one is not an error.
    fn create_directory(&self, path: &str) -> Result<()>;

    fn remove_file(&self, path: &str) -> Result<()>;

    /// Remove a directory and its contents.
    fn remove_directory(&self, path: &str) -> Result<()>;

    /// Rename a file, replacing `target`.
    fn rename(&self, source: &str, target: &str) -> Result<()>;
}

/// Call a C API function whose last parameter is the error handle.
macro_rules! call {
    ($function:ident $(, $argument:expr)* $(,)?) => {{
        let mut err: ffi::duckdb_v2_error_info_handle = ptr::null_mut();
        // SAFETY: the handles come from DuckDB or from this module's owning
        // wrappers and are live; strings are passed with their length.
        let code = unsafe { ffi::$function($($argument,)* &raw mut err) };
        // SAFETY: `err` is null or was just handed to us to own.
        unsafe { check(code, err) }
    }};
}

/// # Safety
/// `err` must be null or an owned error handle.
unsafe fn check(
    code: ffi::DUCKDB_V2_ERROR,
    mut err: ffi::duckdb_v2_error_info_handle,
) -> Result<()> {
    let mut message = String::new();
    if !err.is_null() {
        let mut text: *const c_char = ptr::null();
        let mut len = 0;
        // SAFETY: `err` is live, and the text is copied before `err` goes.
        unsafe {
            ffi::duckdb_v2_error_info_get_text(err, &raw mut text, &raw mut len);
            if !text.is_null() {
                let bytes = std::slice::from_raw_parts(text.cast::<u8>(), len as usize);
                message = String::from_utf8_lossy(bytes).into_owned();
            }
            ffi::duckdb_v2_error_info_destroy(&raw mut err);
        }
    }
    match DuckDBError::try_from(code)? {
        DuckDBError::None => Ok(()),
        code => Err(Error { code, message }),
    }
}

/// Run a callback body, reporting failure through DuckDB's error handle.
fn guard(err: *mut ffi::duckdb_v2_error_info_handle, body: impl FnOnce() -> Result<()>) {
    let result = catch_unwind(AssertUnwindSafe(body))
        .unwrap_or_else(|_| Err(Error::internal("panic in a file system callback")));
    let Err(error) = result else { return };
    // SAFETY: DuckDB passes null or a pointer to a live error handle, and
    // copies the text.
    unsafe {
        if err.is_null() || (*err).is_null() {
            return;
        }
        ffi::duckdb_v2_error_info_set_code(*err, error.code.into());
        ffi::duckdb_v2_error_info_set_text(
            *err,
            error.message.as_ptr().cast(),
            error.message.len() as u64,
        );
    }
}

/// # Safety
/// `data` must point to `len` bytes that outlive the returned string.
unsafe fn string<'a>(data: *const c_char, len: u64) -> Result<&'a str> {
    // SAFETY: guaranteed by the caller.
    let bytes = unsafe { slice(data.cast(), len) };
    std::str::from_utf8(bytes).map_err(|_| Error::invalid_input("path is not valid UTF-8"))
}

/// # Safety
/// `data` must point to `len` values that outlive the slice, or `len` must be 0.
unsafe fn slice<'a, T>(data: *const T, len: u64) -> &'a [T] {
    if len == 0 {
        return &[];
    }
    // SAFETY: guaranteed by the caller.
    unsafe { std::slice::from_raw_parts(data, len as usize) }
}

fn opaque<T>(value: T) -> ffi::duckdb_v2_opaque {
    unsafe extern "C" fn destroy<T>(data: *mut c_void) {
        // SAFETY: `data` is the box below, and DuckDB destroys it once. A
        // panicking destructor must not unwind into DuckDB.
        let _ = catch_unwind(AssertUnwindSafe(|| unsafe {
            drop(Box::from_raw(data.cast::<T>()))
        }));
    }
    ffi::duckdb_v2_opaque {
        ptr: Box::into_raw(Box::new(value)).cast(),
        destroy: Some(destroy::<T>),
        equals: None,
    }
}

struct RawMetadata(ffi::duckdb_v2_file_metadata_handle);

impl RawMetadata {
    fn new(metadata: &Metadata) -> Result<Self> {
        let mut raw = Self(ptr::null_mut());
        call!(duckdb_v2_file_metadata_create, &raw mut raw.0)?;
        call!(
            duckdb_v2_file_metadata_set_type,
            raw.0,
            metadata.file_type.into()
        )?;
        if metadata.file_type == FileType::Regular {
            call!(duckdb_v2_file_metadata_set_size, raw.0, metadata.size)?;
        }
        if let Some(modified) = metadata.modified_us {
            call!(duckdb_v2_file_metadata_set_last_modified, raw.0, modified)?;
        }
        Ok(raw)
    }

    /// Give up ownership, for a callback's out parameter.
    fn into_raw(self) -> ffi::duckdb_v2_file_metadata_handle {
        std::mem::ManuallyDrop::new(self).0
    }
}

impl Drop for RawMetadata {
    fn drop(&mut self) {
        // SAFETY: the handle is null or owned by `self`.
        unsafe { ffi::duckdb_v2_file_metadata_destroy(&raw mut self.0) };
    }
}

impl From<FileType> for ffi::DUCKDB_V2_FILE_TYPE {
    fn from(file_type: FileType) -> Self {
        match file_type {
            FileType::Regular => Self::DUCKDB_V2_FILE_TYPE_REGULAR,
            FileType::Directory => Self::DUCKDB_V2_FILE_TYPE_DIRECTORY,
        }
    }
}

/// Collects the entries of a directory or the matches of a glob.
pub struct Listing(ffi::duckdb_v2_file_listing_handle);

impl Listing {
    pub fn add(&mut self, path: &str, metadata: &Metadata) -> Result<()> {
        let raw = RawMetadata::new(metadata)?;
        let mut view = ptr::null_mut();
        call!(duckdb_v2_file_metadata_as_view, raw.0, &raw mut view)?;
        call!(
            duckdb_v2_file_listing_add_entry,
            self.0,
            path.as_ptr().cast(),
            path.len() as u64,
            metadata.file_type.into(),
            view,
        )
    }

    /// Fill a listing and hand it to DuckDB through a callback's out parameter.
    ///
    /// # Safety
    /// `out` must be valid for writes.
    unsafe fn report(
        out: *mut ffi::duckdb_v2_file_listing_handle,
        fill: impl FnOnce(&mut Self) -> Result<()>,
    ) -> Result<()> {
        let mut listing = Self(ptr::null_mut());
        call!(duckdb_v2_file_listing_create, &raw mut listing.0)?;
        fill(&mut listing)?;
        // SAFETY: guaranteed by the caller.
        unsafe { *out = std::mem::ManuallyDrop::new(listing).0 };
        Ok(())
    }
}

impl Drop for Listing {
    fn drop(&mut self) {
        // SAFETY: the handle is null or owned by `self`.
        unsafe { ffi::duckdb_v2_file_listing_destroy(&raw mut self.0) };
    }
}

/// Make `file_system` handle every path that starts with `prefix`.
pub fn register<F: FileSystem>(
    extension: &Extension,
    name: &str,
    prefix: &str,
    file_system: Arc<F>,
) -> Result<()> {
    struct Builder(ffi::duckdb_v2_vfs_handle);
    impl Drop for Builder {
        fn drop(&mut self) {
            // SAFETY: the handle is null or owned by `self`.
            unsafe { ffi::duckdb_v2_vfs_destroy(&raw mut self.0) };
        }
    }

    let mut vfs = Builder(ptr::null_mut());
    // SAFETY: the extension outlives this call.
    let extension = unsafe { extension.get_raw() };
    call!(
        duckdb_v2_vfs_create_with_extension,
        extension,
        &raw mut vfs.0
    )?;
    let vfs = vfs.0;
    call!(
        duckdb_v2_vfs_set_name,
        vfs,
        name.as_ptr().cast(),
        name.len() as u64
    )?;
    call!(
        duckdb_v2_vfs_add_prefix,
        vfs,
        prefix.as_ptr().cast(),
        prefix.len() as u64
    )?;
    call!(duckdb_v2_vfs_set_user_data, vfs, &mut opaque(file_system))?;
    call!(duckdb_v2_vfs_set_file_open_callback, vfs, Some(open::<F>))?;
    call!(duckdb_v2_vfs_set_file_close_callback, vfs, Some(close::<F>))?;
    call!(duckdb_v2_vfs_set_file_abort_callback, vfs, Some(abort::<F>))?;
    call!(
        duckdb_v2_vfs_set_file_read_at_callback,
        vfs,
        Some(read_at::<F>)
    )?;
    call!(
        duckdb_v2_vfs_set_file_write_at_callback,
        vfs,
        Some(write_at::<F>)
    )?;
    call!(
        duckdb_v2_vfs_set_file_stat_callback,
        vfs,
        Some(file_stat::<F>)
    )?;
    call!(duckdb_v2_vfs_set_stat_callback, vfs, Some(stat::<F>))?;
    call!(duckdb_v2_vfs_set_list_callback, vfs, Some(list::<F>))?;
    call!(duckdb_v2_vfs_set_glob_callback, vfs, Some(glob::<F>))?;
    call!(
        duckdb_v2_vfs_set_remove_file_callback,
        vfs,
        Some(remove_file::<F>)
    )?;
    call!(
        duckdb_v2_vfs_set_create_directory_callback,
        vfs,
        Some(create_directory::<F>)
    )?;
    call!(
        duckdb_v2_vfs_set_remove_directory_callback,
        vfs,
        Some(remove_directory::<F>)
    )?;
    call!(duckdb_v2_vfs_set_move_callback, vfs, Some(rename::<F>))?;
    call!(duckdb_v2_vfs_register, vfs)
}

/// The state DuckDB keeps for an open file.
struct OpenFile<T> {
    file: T,
    /// From the listing that found the file, so no extra request is needed.
    modified_us: Option<i64>,
}

/// # Safety
/// `info` must be the live handle of a callback of a file system of type `F`.
unsafe fn file_system<'a, F: FileSystem>(info: ffi::duckdb_v2_vfs_info_handle) -> Result<&'a F> {
    let mut data = ptr::null_mut();
    call!(duckdb_v2_vfs_info_get_user_data, info, &raw mut data)?;
    // SAFETY: `register` attached an `Arc<F>`, which lives as long as the
    // registered file system.
    unsafe { data.cast::<Arc<F>>().as_ref() }
        .map(Arc::as_ref)
        .ok_or_else(|| Error::internal("file system state is missing"))
}

/// # Safety
/// `file` must be the state `open` attached for a file system of type `F`.
unsafe fn open_file<'a, F: FileSystem>(file: *mut c_void) -> &'a OpenFile<F::File> {
    // SAFETY: guaranteed by the caller; DuckDB keeps it until after "close".
    unsafe { &*file.cast() }
}

fn known_modified(view: ffi::duckdb_v2_file_metadata_view_handle) -> Result<Option<i64>> {
    if view.is_null() {
        return Ok(None);
    }
    let (mut modified, mut known) = (0, false);
    call!(
        duckdb_v2_file_metadata_view_get_last_modified,
        view,
        &raw mut modified,
        &raw mut known
    )?;
    Ok(known.then_some(modified))
}

/// Files are written front to back, so nothing can be opened for both reading
/// and writing. DuckDB asks for that when it attaches a writable database.
fn open_mode(flags: &[ffi::DUCKDB_V2_FILE_FLAG]) -> Result<OpenMode> {
    use ffi::DUCKDB_V2_FILE_FLAG as Flag;
    let has = |flag| flags.contains(&flag);
    let write = has(Flag::DUCKDB_V2_FILE_FLAG_WRITE) || has(Flag::DUCKDB_V2_FILE_FLAG_APPEND);
    match (has(Flag::DUCKDB_V2_FILE_FLAG_READ), write) {
        (true, true) => Err(Error {
            code: DuckDBError::IoGeneral,
            message: "this file system cannot open a file for both reading and writing; attach databases as READ_ONLY"
                .to_owned(),
        }),
        (_, true) => Ok(OpenMode::Write {
            overwrite: has(Flag::DUCKDB_V2_FILE_FLAG_CREATE_NEW)
                && !has(Flag::DUCKDB_V2_FILE_FLAG_EXCLUSIVE_CREATE),
        }),
        _ => Ok(OpenMode::Read),
    }
}

// SAFETY (all callbacks below): DuckDB calls them with live handles, strings
// and buffers of the given length, writable out parameters, and the state
// that `register` and `open` attached.

unsafe extern "C" fn open<F: FileSystem>(
    info: ffi::duckdb_v2_vfs_info_handle,
    op_info: ffi::duckdb_v2_vfs_file_open_info_handle,
    path: *const c_char,
    path_length: u64,
    flags: *const ffi::DUCKDB_V2_FILE_FLAG,
    flag_count: u64,
    metadata: ffi::duckdb_v2_file_metadata_view_handle,
    _out_metadata: *mut ffi::duckdb_v2_file_metadata_handle,
    err: *mut ffi::duckdb_v2_error_info_handle,
) {
    guard(err, || {
        let (file_system, path, flags) = unsafe {
            (
                file_system::<F>(info)?,
                string(path, path_length)?,
                slice(flags, flag_count),
            )
        };
        let mode = open_mode(flags)?;
        let file = file_system.open(path, mode)?;
        if !file.is_seekable() {
            call!(
                duckdb_v2_vfs_file_open_set_property,
                op_info,
                ffi::DUCKDB_V2_FILE_PROPERTY::DUCKDB_V2_FILE_PROPERTY_IS_SEEKABLE,
                false,
            )?;
        }
        let modified_us = match mode {
            OpenMode::Read => known_modified(metadata)?,
            OpenMode::Write { .. } => None,
        };
        call!(
            duckdb_v2_vfs_file_open_set_data,
            op_info,
            &mut opaque(OpenFile { file, modified_us })
        )
    });
}

unsafe extern "C" fn close<F: FileSystem>(
    _info: ffi::duckdb_v2_vfs_info_handle,
    _op_info: ffi::duckdb_v2_vfs_file_close_info_handle,
    file: *mut c_void,
    err: *mut ffi::duckdb_v2_error_info_handle,
) {
    guard(err, || unsafe { open_file::<F>(file) }.file.close());
}

unsafe extern "C" fn abort<F: FileSystem>(
    info: ffi::duckdb_v2_vfs_info_handle,
    _op_info: ffi::duckdb_v2_vfs_file_abort_info_handle,
    file: *mut c_void,
    err: *mut ffi::duckdb_v2_error_info_handle,
) {
    guard(err, || unsafe {
        file_system::<F>(info)?.abort(&open_file::<F>(file).file)
    });
}

unsafe extern "C" fn read_at<F: FileSystem>(
    _info: ffi::duckdb_v2_vfs_info_handle,
    _op_info: ffi::duckdb_v2_vfs_file_read_at_info_handle,
    file: *mut c_void,
    buffer: *mut c_void,
    buffer_size: u64,
    location: u64,
    bytes_read: *mut u64,
    err: *mut ffi::duckdb_v2_error_info_handle,
) {
    guard(err, || {
        let read = if buffer_size == 0 {
            0
        } else {
            let buffer = unsafe {
                std::slice::from_raw_parts_mut(buffer.cast::<u8>(), buffer_size as usize)
            };
            unsafe { open_file::<F>(file) }
                .file
                .read_at(buffer, location)?
        };
        unsafe { *bytes_read = read as u64 };
        Ok(())
    });
}

/// Only non-seekable files are written, so `location` is always the end.
unsafe extern "C" fn write_at<F: FileSystem>(
    _info: ffi::duckdb_v2_vfs_info_handle,
    _op_info: ffi::duckdb_v2_vfs_file_write_at_info_handle,
    file: *mut c_void,
    buffer: *const c_void,
    buffer_size: u64,
    _location: u64,
    bytes_written: *mut u64,
    err: *mut ffi::duckdb_v2_error_info_handle,
) {
    guard(err, || {
        let data = unsafe { slice(buffer.cast::<u8>(), buffer_size) };
        unsafe { open_file::<F>(file) }.file.append(data)?;
        unsafe { *bytes_written = buffer_size };
        Ok(())
    });
}

unsafe extern "C" fn file_stat<F: FileSystem>(
    _info: ffi::duckdb_v2_vfs_info_handle,
    _op_info: ffi::duckdb_v2_vfs_file_stat_info_handle,
    file: *mut c_void,
    metadata: *mut ffi::duckdb_v2_file_metadata_handle,
    err: *mut ffi::duckdb_v2_error_info_handle,
) {
    guard(err, || {
        let open = unsafe { open_file::<F>(file) };
        let raw = RawMetadata::new(&Metadata {
            file_type: FileType::Regular,
            size: open.file.size(),
            modified_us: open.modified_us,
        })?;
        unsafe { *metadata = raw.into_raw() };
        Ok(())
    });
}

unsafe extern "C" fn stat<F: FileSystem>(
    info: ffi::duckdb_v2_vfs_info_handle,
    _op_info: ffi::duckdb_v2_vfs_stat_info_handle,
    path: *const c_char,
    path_length: u64,
    metadata: *mut ffi::duckdb_v2_file_metadata_handle,
    exists: *mut bool,
    err: *mut ffi::duckdb_v2_error_info_handle,
) {
    guard(err, || {
        let (file_system, path) = unsafe { (file_system::<F>(info)?, string(path, path_length)?) };
        if let Some(found) = file_system.stat(path)? {
            let raw = RawMetadata::new(&found)?;
            unsafe {
                *metadata = raw.into_raw();
                *exists = true;
            }
        }
        Ok(())
    });
}

unsafe extern "C" fn list<F: FileSystem>(
    info: ffi::duckdb_v2_vfs_info_handle,
    _op_info: ffi::duckdb_v2_vfs_list_info_handle,
    path: *const c_char,
    path_length: u64,
    listing: *mut ffi::duckdb_v2_file_listing_handle,
    err: *mut ffi::duckdb_v2_error_info_handle,
) {
    guard(err, || unsafe {
        let (file_system, path) = (file_system::<F>(info)?, string(path, path_length)?);
        Listing::report(listing, |entries| file_system.list(path, entries))
    });
}

unsafe extern "C" fn glob<F: FileSystem>(
    info: ffi::duckdb_v2_vfs_info_handle,
    _op_info: ffi::duckdb_v2_vfs_glob_info_handle,
    pattern: *const c_char,
    pattern_length: u64,
    listing: *mut ffi::duckdb_v2_file_listing_handle,
    err: *mut ffi::duckdb_v2_error_info_handle,
) {
    guard(err, || {
        let mut context = ptr::null_mut();
        call!(duckdb_v2_vfs_info_try_get_context, info, &raw mut context)?;
        // SAFETY: a non-null context is borrowed for this callback, and the
        // wrapper does not outlive it.
        let context = (!context.is_null()).then(|| unsafe { Context::from_raw(context) });
        unsafe {
            let (file_system, pattern) =
                (file_system::<F>(info)?, string(pattern, pattern_length)?);
            Listing::report(listing, |entries| {
                file_system.glob(context.as_ref(), pattern, entries)
            })
        }
    });
}

unsafe extern "C" fn remove_file<F: FileSystem>(
    info: ffi::duckdb_v2_vfs_info_handle,
    _op_info: ffi::duckdb_v2_vfs_remove_file_info_handle,
    path: *const c_char,
    path_length: u64,
    err: *mut ffi::duckdb_v2_error_info_handle,
) {
    guard(err, || unsafe {
        file_system::<F>(info)?.remove_file(string(path, path_length)?)
    });
}

unsafe extern "C" fn create_directory<F: FileSystem>(
    info: ffi::duckdb_v2_vfs_info_handle,
    _op_info: ffi::duckdb_v2_vfs_create_directory_info_handle,
    path: *const c_char,
    path_length: u64,
    err: *mut ffi::duckdb_v2_error_info_handle,
) {
    guard(err, || unsafe {
        file_system::<F>(info)?.create_directory(string(path, path_length)?)
    });
}

unsafe extern "C" fn remove_directory<F: FileSystem>(
    info: ffi::duckdb_v2_vfs_info_handle,
    _op_info: ffi::duckdb_v2_vfs_remove_directory_info_handle,
    path: *const c_char,
    path_length: u64,
    err: *mut ffi::duckdb_v2_error_info_handle,
) {
    guard(err, || unsafe {
        file_system::<F>(info)?.remove_directory(string(path, path_length)?)
    });
}

unsafe extern "C" fn rename<F: FileSystem>(
    info: ffi::duckdb_v2_vfs_info_handle,
    _op_info: ffi::duckdb_v2_vfs_move_info_handle,
    source: *const c_char,
    source_length: u64,
    target: *const c_char,
    target_length: u64,
    err: *mut ffi::duckdb_v2_error_info_handle,
) {
    guard(err, || unsafe {
        let (source, target) = (
            string(source, source_length)?,
            string(target, target_length)?,
        );
        file_system::<F>(info)?.rename(source, target)
    });
}

#[cfg(test)]
mod test {
    use super::*;
    use ffi::DUCKDB_V2_FILE_FLAG as Flag;

    #[test]
    fn only_create_new_overwrites() {
        let write = Flag::DUCKDB_V2_FILE_FLAG_WRITE;
        assert_eq!(
            open_mode(&[Flag::DUCKDB_V2_FILE_FLAG_READ]).unwrap(),
            OpenMode::Read
        );
        assert_eq!(
            open_mode(&[write, Flag::DUCKDB_V2_FILE_FLAG_CREATE_NEW]).unwrap(),
            OpenMode::Write { overwrite: true }
        );
        for flag in [
            Flag::DUCKDB_V2_FILE_FLAG_CREATE,
            Flag::DUCKDB_V2_FILE_FLAG_APPEND,
        ] {
            assert_eq!(
                open_mode(&[write, flag]).unwrap(),
                OpenMode::Write { overwrite: false }
            );
        }
    }

    #[test]
    fn exclusive_create_never_overwrites() {
        let flags = [
            Flag::DUCKDB_V2_FILE_FLAG_WRITE,
            Flag::DUCKDB_V2_FILE_FLAG_CREATE_NEW,
            Flag::DUCKDB_V2_FILE_FLAG_EXCLUSIVE_CREATE,
        ];
        assert_eq!(
            open_mode(&flags).unwrap(),
            OpenMode::Write { overwrite: false }
        );
    }

    #[test]
    fn read_write_is_refused() {
        let flags = [
            Flag::DUCKDB_V2_FILE_FLAG_READ,
            Flag::DUCKDB_V2_FILE_FLAG_WRITE,
        ];
        assert!(open_mode(&flags).is_err());
    }
}
