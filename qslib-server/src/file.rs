//! Named-context file and directory API.
//! Paths stay under configured roots; writes use atomic rename.

use std::collections::{BTreeMap, HashSet};
use std::ffi::OsString;
use std::io::{Read, Seek, Write};
use std::path::{Component, Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::{Body, Bytes};
use axum::extract::{Extension, Path as AxumPath, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use glob::{MatchOptions, Pattern};
use qslib_core::server_api::ListEntryDto;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::fs::File;
use tokio::io::AsyncWriteExt;
use tokio::sync::Semaphore;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::io::ReaderStream;
use zip::write::{SimpleFileOptions, StreamWriter};
use zip::{CompressionMethod, ZipWriter};

use crate::auth::{require_role, Principal, Role};
use crate::error::ServerError;
use crate::links::{encode_rel_path, encode_segment, Hal};
use crate::state::AppState;

fn file_url(context: &str, rel: &str) -> String {
    format!(
        "/api/v1/files/{}/{}",
        encode_segment(context),
        encode_rel_path(rel)
    )
}

/// Streaming read buffer.
const READ_BUFFER: usize = 256 * 1024;

/// Size of each chunk of an archive download.
const ARCHIVE_CHUNK: usize = 64 * 1024;

/// Archive permits cover both construction and response streaming.
const MAX_ARCHIVE_JOBS: usize = 2;
const MAX_ARCHIVE_PATHS: usize = 100_000;
const MAX_ARCHIVE_BYTES: u64 = 2 * 1024 * 1024 * 1024;
const MAX_ARCHIVE_EXCLUSIONS: usize = 64;
static ARCHIVE_JOBS: Semaphore = Semaphore::const_new(MAX_ARCHIVE_JOBS);

const MAX_LIST_JOBS: usize = 4;
const MAX_LIST_PATHS: usize = 20_000;
const MAX_LIST_DEPTH: usize = 64;
const MAX_LIST_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
const MAX_DIRECTORY_METADATA_BYTES: usize = 1024 * 1024;
static LIST_JOBS: Semaphore = Semaphore::const_new(MAX_LIST_JOBS);

/// Uploads hold their whole body in memory, so only this many are read at once.
const MAX_UPLOAD_JOBS: usize = 2;
static UPLOAD_JOBS: Semaphore = Semaphore::const_new(MAX_UPLOAD_JOBS);

/// Middleware for file and package uploads: later uploads wait until fewer
/// than `MAX_UPLOAD_JOBS` are being received and handled. Callers without
/// the Controller role are refused before they take a place.
pub(crate) async fn upload_slot(
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Result<Response, ServerError> {
    if let Some(principal) = request.extensions().get::<Principal>() {
        require_role(Extension(principal.clone()), Role::Controller)?;
    }
    let _permit = UPLOAD_JOBS
        .acquire()
        .await
        .map_err(|_| ServerError::internal("upload limit is closed"))?;
    Ok(next.run(request).await)
}

/// Normalize a relative path, rejecting roots, prefixes, and parent traversal.
fn safe_relative(rel: &str) -> Result<PathBuf, ServerError> {
    let mut safe = PathBuf::new();
    for comp in Path::new(rel).components() {
        match comp {
            Component::Normal(c) => safe.push(c),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(ServerError::forbidden(
                    "path escapes the file root (`..`, absolute, or prefix component)",
                ));
            }
        }
    }
    Ok(safe)
}

/// Canonicalize a path and reject symlink escapes from `root`.
pub async fn resolve_under_root(root: &Path, rel: &str) -> Result<PathBuf, ServerError> {
    let safe = safe_relative(rel)?;

    let joined = root.join(&safe);

    let canonical = tokio::fs::canonicalize(&joined)
        .await
        .map_err(|_| ServerError::not_found("file not found"))?;

    if !canonical.starts_with(root) {
        return Err(ServerError::forbidden(
            "path escapes the file root via symlink",
        ));
    }
    Ok(canonical)
}

/// Resolve a write parent while keeping the final name out of symlink traversal.
async fn resolve_write_target(root: &Path, rel: &str) -> Result<(PathBuf, OsString), ServerError> {
    let safe = safe_relative(rel)?;

    let file_name = safe
        .file_name()
        .map(|s| s.to_os_string())
        .ok_or_else(|| ServerError::bad_request("no file name in path"))?;
    let parent_rel = safe.parent().map(Path::to_path_buf).unwrap_or_default();

    // Walk from the canonical root so creation never precedes symlink checks.
    let mut parent = root.to_path_buf();
    for comp in parent_rel.components() {
        let Component::Normal(name) = comp else {
            unreachable!("safe_relative returned a non-normal component")
        };
        let next = parent.join(name);
        let mut meta = tokio::fs::symlink_metadata(&next).await;
        if matches!(&meta, Err(e) if e.kind() == std::io::ErrorKind::NotFound) {
            match tokio::fs::create_dir(&next).await {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(e) => {
                    return Err(ServerError::internal(format!(
                        "failed to create parent directory: {e}"
                    )))
                }
            }
            meta = tokio::fs::symlink_metadata(&next).await;
        }

        let meta = meta.map_err(|e| {
            ServerError::internal(format!("failed to inspect parent directory: {e}"))
        })?;
        if meta.file_type().is_symlink() {
            let canonical = tokio::fs::canonicalize(&next).await.map_err(|e| {
                ServerError::internal(format!("failed to resolve parent symlink: {e}"))
            })?;
            if !canonical.starts_with(root) {
                return Err(ServerError::forbidden(
                    "path escapes the file root via symlink",
                ));
            }
            let target_meta = tokio::fs::metadata(&canonical).await.map_err(|e| {
                ServerError::internal(format!("failed to inspect parent symlink target: {e}"))
            })?;
            if !target_meta.is_dir() {
                return Err(ServerError::bad_request(
                    "a parent path component is not a directory",
                ));
            }
            parent = canonical;
        } else if meta.is_dir() {
            parent = next;
        } else {
            return Err(ServerError::bad_request(
                "a parent path component is not a directory",
            ));
        }
    }
    Ok((parent, file_name))
}

/// A parsed, validated single byte range.
#[derive(Debug, PartialEq, Eq)]
pub enum RangeResult {
    /// No `Range` header present: serve the whole file.
    Full,
    /// A satisfiable single range `[start, end]` inclusive.
    Satisfiable { start: u64, end: u64 },
    /// The range is syntactically valid but not satisfiable for this size.
    Unsatisfiable,
    /// The `Range` header is malformed or multi-range: ignore it, serve whole.
    Ignore,
}

/// Parse one byte range. Malformed and multi-range values select the full file.
pub fn parse_range(value: &str, size: u64) -> RangeResult {
    let Some(spec) = value.trim().strip_prefix("bytes=") else {
        return RangeResult::Ignore;
    };
    let spec = spec.trim();
    if spec.contains(',') {
        return RangeResult::Ignore;
    }
    let Some((start_s, end_s)) = spec.split_once('-') else {
        return RangeResult::Ignore;
    };
    let start_s = start_s.trim();
    let end_s = end_s.trim();

    if start_s.is_empty() {
        let n: u64 = match end_s.parse() {
            Ok(n) => n,
            Err(_) => return RangeResult::Ignore,
        };
        if n == 0 {
            return RangeResult::Unsatisfiable;
        }
        if size == 0 {
            return RangeResult::Unsatisfiable;
        }
        let start = size.saturating_sub(n);
        return RangeResult::Satisfiable {
            start,
            end: size - 1,
        };
    }

    let start: u64 = match start_s.parse() {
        Ok(s) => s,
        Err(_) => return RangeResult::Ignore,
    };
    if start >= size {
        return RangeResult::Unsatisfiable;
    }
    let end: u64 = if end_s.is_empty() {
        size - 1
    } else {
        match end_s.parse::<u64>() {
            Ok(e) => e.min(size - 1),
            Err(_) => return RangeResult::Ignore,
        }
    };
    if end < start {
        return RangeResult::Ignore;
    }
    RangeResult::Satisfiable { start, end }
}

/// Whether an `If-Range` value still identifies the file, so that `Range`
/// applies. An entity tag must match strongly, and a date must equal the
/// file's `Last-Modified` time to the second; otherwise the whole file is sent.
fn if_range_matches(value: &HeaderValue, current_etag: &str, modified: Option<SystemTime>) -> bool {
    let Ok(value) = value.to_str() else {
        return false;
    };
    let value = value.trim();
    if value.starts_with('"') {
        return value == current_etag;
    }
    if value.starts_with("W/") {
        return false;
    }
    let seconds = |time: SystemTime| time.duration_since(UNIX_EPOCH).ok().map(|d| d.as_secs());
    match (httpdate::parse_http_date(value), modified) {
        (Ok(date), Some(modified)) => seconds(date).is_some() && seconds(date) == seconds(modified),
        _ => false,
    }
}

/// Compute the strong ETag `"<size>-<mtime_ns>"`.
fn etag(size: u64, modified: Option<SystemTime>) -> String {
    let mtime_ns = modified
        .and_then(|m| m.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("\"{size}-{mtime_ns}\"")
}

pub async fn serve_file(
    State(state): State<AppState>,
    method: Method,
    AxumPath((context, rel)): AxumPath<(String, String)>,
    headers: HeaderMap,
) -> Result<Response, ServerError> {
    let root = state.context_root(&context)?;
    let path = resolve_under_root(root, &rel).await?;
    let file = open_file(&path).await?;

    response_for_file(file, method, &headers, None).await
}

async fn response_for_file(
    mut file: File,
    method: Method,
    headers: &HeaderMap,
    max_size: Option<u64>,
) -> Result<Response, ServerError> {
    let meta = file
        .metadata()
        .await
        .map_err(|error| ServerError::internal(format!("failed to inspect open file: {error}")))?;
    // Never stream FIFOs, devices, sockets, or directories as files.
    if !meta.is_file() {
        return Err(ServerError::not_found("not a regular file"));
    }
    let size = meta.len();
    if let Some(limit) = max_size {
        if size > limit {
            return Err(ServerError::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                "file_too_large",
                format!("file exceeds the {limit} byte response limit"),
            ));
        }
    }
    let modified = meta.modified().ok();

    let mut resp_headers = HeaderMap::new();
    resp_headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    resp_headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    let current_etag = etag(size, modified);
    if let Ok(v) = HeaderValue::from_str(&current_etag) {
        resp_headers.insert(header::ETAG, v);
    }
    if let Some(m) = modified {
        if let Ok(v) = HeaderValue::from_str(&httpdate::fmt_http_date(m)) {
            resp_headers.insert(header::LAST_MODIFIED, v);
        }
    }

    let range = headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .map(|v| parse_range(v, size))
        .unwrap_or(RangeResult::Full);
    let range = match headers.get(header::IF_RANGE) {
        Some(value) if !if_range_matches(value, &current_etag, modified) => RangeResult::Full,
        _ => range,
    };

    let is_head = method == Method::HEAD;

    match range {
        RangeResult::Unsatisfiable => {
            resp_headers.insert(
                header::CONTENT_RANGE,
                HeaderValue::from_str(&format!("bytes */{size}")).unwrap(),
            );
            Ok((StatusCode::RANGE_NOT_SATISFIABLE, resp_headers).into_response())
        }
        RangeResult::Full | RangeResult::Ignore => {
            resp_headers.insert(header::CONTENT_LENGTH, HeaderValue::from(size));
            if is_head {
                return Ok((StatusCode::OK, resp_headers).into_response());
            }
            use tokio::io::AsyncReadExt;
            let body = Body::from_stream(ReaderStream::with_capacity(file.take(size), READ_BUFFER));
            Ok((StatusCode::OK, resp_headers, body).into_response())
        }
        RangeResult::Satisfiable { start, end } => {
            let len = end - start + 1;
            resp_headers.insert(header::CONTENT_LENGTH, HeaderValue::from(len));
            resp_headers.insert(
                header::CONTENT_RANGE,
                HeaderValue::from_str(&format!("bytes {start}-{end}/{size}")).unwrap(),
            );
            if is_head {
                return Ok((StatusCode::PARTIAL_CONTENT, resp_headers).into_response());
            }
            use tokio::io::{AsyncReadExt, AsyncSeekExt};
            file.seek(std::io::SeekFrom::Start(start))
                .await
                .map_err(|e| ServerError::internal(format!("seek failed: {e}")))?;
            let limited = file.take(len);
            let body = Body::from_stream(ReaderStream::with_capacity(limited, READ_BUFFER));
            Ok((StatusCode::PARTIAL_CONTENT, resp_headers, body).into_response())
        }
    }
}

pub(crate) async fn serve_bounded_file(
    path: &Path,
    max_size: u64,
    content_type: &'static str,
) -> Result<Response, ServerError> {
    serve_open_bounded_file(open_file(path).await?, max_size, content_type).await
}

pub(crate) async fn serve_open_bounded_file(
    file: File,
    max_size: u64,
    content_type: &'static str,
) -> Result<Response, ServerError> {
    let mut response =
        response_for_file(file, Method::GET, &HeaderMap::new(), Some(max_size)).await?;
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    Ok(response)
}

pub(crate) async fn open_file(path: &Path) -> Result<File, ServerError> {
    let mut options = tokio::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    options
        .open(path)
        .await
        .map_err(|error| match error.kind() {
            std::io::ErrorKind::NotFound => ServerError::not_found("file not found"),
            _ => ServerError::internal(format!("failed to open file: {error}")),
        })
}

async fn open_upload_temp(path: &Path) -> std::io::Result<File> {
    let mut options = tokio::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NOFOLLOW);
    options.open(path).await
}

async fn create_upload_temp(parent: &Path) -> Result<(PathBuf, File), ServerError> {
    for _ in 0..8 {
        let path = parent.join(format!(".qslib-upload-{}", uuid::Uuid::new_v4()));
        match open_upload_temp(&path).await {
            Ok(file) => return Ok((path, file)),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => {
                return Err(ServerError::internal(format!(
                    "failed to create upload temporary file: {error}"
                )))
            }
        }
    }
    Err(ServerError::internal(
        "failed to allocate an upload temporary file",
    ))
}

/// Atomically replace a file beneath a named context, creating its parents.
pub async fn put_file(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    AxumPath((context, rel)): AxumPath<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, ServerError> {
    require_role(Extension(principal), Role::Controller)?;
    state.require_file_writes()?;

    let root = state.context_root(&context)?.to_path_buf();
    let _transaction = state.filesystem_transaction.lock().await;
    tokio::fs::create_dir_all(&root)
        .await
        .map_err(|e| ServerError::internal(format!("failed to create context root: {e}")))?;
    let (parent, file_name) = resolve_write_target(&root, &rel).await?;
    let target = parent.join(&file_name);

    let existed = match tokio::fs::symlink_metadata(&target).await {
        Ok(_) => true,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => {
            return Err(ServerError::internal(format!(
                "failed to inspect upload target: {error}"
            )))
        }
    };

    let mut if_match_values = headers.get_all(header::IF_MATCH).iter();
    if let Some(expected) = if_match_values.next() {
        if if_match_values.next().is_some() {
            return Err(ServerError::bad_request(
                "multiple If-Match headers are not supported",
            ));
        }
        let expected = expected
            .to_str()
            .map_err(|_| ServerError::bad_request("If-Match must be a valid HTTP ETag"))?;
        let current = match tokio::fs::metadata(&target).await {
            Ok(metadata) if metadata.is_file() => etag(metadata.len(), metadata.modified().ok()),
            _ => return Err(ServerError::conflict("If-Match target does not exist")),
        };
        if expected != "*" && expected != current {
            return Err(ServerError::conflict(format!(
                "ETag mismatch: current value is {current}"
            )));
        }
    }

    let size = body.len();
    let (tmp, mut temp_file) = create_upload_temp(&parent).await?;
    if let Err(e) = temp_file.write_all(&body).await {
        drop(temp_file);
        let _ = tokio::fs::remove_file(&tmp).await;
        return Err(ServerError::internal(format!(
            "failed to write uploaded file: {e}"
        )));
    }
    if let Err(e) = temp_file.flush().await {
        drop(temp_file);
        let _ = tokio::fs::remove_file(&tmp).await;
        return Err(ServerError::internal(format!(
            "failed to flush uploaded file: {e}"
        )));
    }
    drop(temp_file);
    if let Err(e) = tokio::fs::rename(&tmp, &target).await {
        let _ = tokio::fs::remove_file(&tmp).await;
        return Err(ServerError::internal(format!(
            "failed to install uploaded file: {e}"
        )));
    }

    let metadata = tokio::fs::metadata(&target)
        .await
        .map_err(post_install_metadata_error)?;
    let new_etag = etag(metadata.len(), metadata.modified().ok());
    let mut response = (
        if existed {
            StatusCode::OK
        } else {
            StatusCode::CREATED
        },
        [(header::ETAG, new_etag)],
        Json(serde_json::json!({ "context": context, "path": rel, "size": size })),
    )
        .into_response();
    if !existed {
        if let Ok(value) = HeaderValue::from_str(&file_url(&context, &rel)) {
            response.headers_mut().insert(header::LOCATION, value);
        }
    }
    Ok(response)
}

fn post_install_metadata_error(error: std::io::Error) -> ServerError {
    // The rename committed, so a retry may not be safe.
    ServerError::internal(format!("failed to inspect uploaded file: {error}")).outcome("unknown")
}

pub async fn archive_dir(
    State(state): State<AppState>,
    AxumPath((context, rel)): AxumPath<(String, String)>,
    Query(query): Query<Vec<(String, String)>>,
) -> Result<Response, ServerError> {
    archive_dir_at(&state, &context, &rel, &query).await
}

pub async fn archive_context_root(
    State(state): State<AppState>,
    AxumPath(context): AxumPath<String>,
    Query(query): Query<Vec<(String, String)>>,
) -> Result<Response, ServerError> {
    archive_dir_at(&state, &context, "", &query).await
}

/// Parse the repeatable `exclude` archive parameter: paths relative to the
/// archived directory, each left out with everything under it.
fn archive_exclusions(query: &[(String, String)]) -> Result<Vec<PathBuf>, ServerError> {
    let exclude = query
        .iter()
        .filter(|(key, _)| key == "exclude")
        .map(|(_, value)| match safe_relative(value) {
            Ok(path) if path.as_os_str().is_empty() => {
                Err(ServerError::bad_request("empty exclude path"))
            }
            result => result,
        })
        .collect::<Result<Vec<_>, _>>()?;
    if exclude.len() > MAX_ARCHIVE_EXCLUSIONS {
        return Err(ServerError::bad_request(format!(
            "at most {MAX_ARCHIVE_EXCLUSIONS} exclude paths are allowed"
        )));
    }
    Ok(exclude)
}

/// The value, or `None` when the path no longer exists.
fn unless_removed<T>(result: std::io::Result<T>, message: &str) -> Result<Option<T>, ServerError> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(ServerError::internal(format!("{message}: {error}"))),
    }
}

async fn archive_dir_at(
    state: &AppState,
    context: &str,
    rel: &str,
    query: &[(String, String)],
) -> Result<Response, ServerError> {
    let exclude = archive_exclusions(query)?;
    let context_root = state.context_root(context)?.to_path_buf();
    let context_root = tokio::fs::canonicalize(&context_root)
        .await
        .map_err(|_| ServerError::not_found("file context root not found"))?;
    let archive_root = resolve_under_root(&context_root, rel).await?;
    let metadata = tokio::fs::metadata(&archive_root)
        .await
        .map_err(|_| ServerError::not_found("directory not found"))?;
    if !metadata.is_dir() {
        return Err(ServerError::bad_request("not a directory"));
    }

    let permit = archive_permit()?;
    let entries = tokio::task::spawn_blocking(move || {
        plan_archive_blocking(&context_root, &archive_root, &exclude)
    })
    .await
    .map_err(|error| ServerError::internal(format!("archive task failed: {error}")))??;
    Ok(stream_archive(permit, entries))
}

#[derive(Deserialize)]
pub struct FileArchiveRequest {
    paths: Vec<String>,
}

/// `POST /api/v1/archives/{context}`: a ZIP archive of the listed files of a
/// context, each named by its normalized relative path. Paths that do not
/// name a regular file, as for file reads, and files removed while the
/// archive is built, are left out.
pub async fn archive_files(
    State(state): State<AppState>,
    AxumPath(context): AxumPath<String>,
    Json(request): Json<FileArchiveRequest>,
) -> Result<Response, ServerError> {
    if request.paths.len() > MAX_ARCHIVE_PATHS {
        return Err(archive_too_large(format!(
            "at most {MAX_ARCHIVE_PATHS} paths may be archived at once"
        )));
    }
    let mut seen = HashSet::new();
    let mut paths = Vec::with_capacity(request.paths.len());
    for path in &request.paths {
        let path = safe_relative(path)?;
        if path.as_os_str().is_empty() {
            return Err(ServerError::bad_request("empty archive path"));
        }
        if seen.insert(path.clone()) {
            paths.push(path);
        }
    }
    let context_root = state.context_root(&context)?.to_path_buf();
    let context_root = tokio::fs::canonicalize(&context_root)
        .await
        .map_err(|_| ServerError::not_found("file context root not found"))?;

    let permit = archive_permit()?;
    let entries =
        tokio::task::spawn_blocking(move || plan_file_archive_blocking(&context_root, &paths))
            .await
            .map_err(|error| ServerError::internal(format!("archive task failed: {error}")))??;
    Ok(stream_archive(permit, entries))
}

fn archive_permit() -> Result<tokio::sync::SemaphorePermit<'static>, ServerError> {
    ARCHIVE_JOBS.try_acquire().map_err(|_| {
        ServerError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "archive_busy",
            "too many archive downloads are active",
        )
        .retryable(true)
    })
}

/// Send the planned files as a ZIP archive, built as it is sent.
fn stream_archive(
    permit: tokio::sync::SemaphorePermit<'static>,
    entries: Vec<ArchiveEntry>,
) -> Response {
    let (sender, receiver) = tokio::sync::mpsc::channel(4);
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let failure = sender.clone();
        let result =
            write_archive_blocking(&entries, ArchiveSender::new(sender)).and_then(|mut output| {
                output.flush().map_err(|error| {
                    ServerError::internal(format!("failed to send archive: {error}"))
                })
            });
        if let Err(error) = result {
            // The reply has begun, so the failure can only be shown by
            // ending the body early.
            let _ = failure.blocking_send(Err(std::io::Error::other(error.message)));
        }
    });

    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/zip"),
    );
    let body = Body::from_stream(ReceiverStream::new(receiver));
    (StatusCode::OK, headers, body).into_response()
}

/// Check the listed files for an archive, leaving out paths that do not
/// name a regular file.
fn plan_file_archive_blocking(
    context_root: &Path,
    paths: &[PathBuf],
) -> Result<Vec<ArchiveEntry>, ServerError> {
    let mut total_bytes = 0u64;
    let mut entries = Vec::new();
    for relative in paths {
        let canonical = match std::fs::canonicalize(context_root.join(relative)) {
            Ok(path) => path,
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
                ) =>
            {
                continue
            }
            Err(error) => {
                return Err(ServerError::internal(format!(
                    "failed to resolve archive file: {error}"
                )))
            }
        };
        if !canonical.starts_with(context_root) {
            return Err(ServerError::forbidden(
                "archive file escapes the file context",
            ));
        }
        let Some(metadata) = unless_removed(
            std::fs::metadata(&canonical),
            "failed to inspect archive file",
        )?
        else {
            continue;
        };
        if !metadata.is_file() {
            continue;
        }
        total_bytes = total_bytes.saturating_add(metadata.len());
        if total_bytes > MAX_ARCHIVE_BYTES {
            return Err(archive_too_large(format!(
                "archive contents exceed {MAX_ARCHIVE_BYTES} bytes"
            )));
        }
        entries.push(ArchiveEntry {
            member_name: archive_member_name(relative)?,
            source: canonical,
            metadata,
        });
    }
    Ok(entries)
}

#[derive(Debug)]
struct ArchiveEntry {
    source: PathBuf,
    member_name: String,
    metadata: std::fs::Metadata,
}

/// Output for a ZIP writer that sends the archive in chunks of
/// `ARCHIVE_CHUNK` bytes as it is written.
struct ArchiveSender {
    sender: tokio::sync::mpsc::Sender<Result<Bytes, std::io::Error>>,
    buffer: Vec<u8>,
}

impl ArchiveSender {
    fn new(sender: tokio::sync::mpsc::Sender<Result<Bytes, std::io::Error>>) -> Self {
        Self {
            sender,
            buffer: Vec::with_capacity(ARCHIVE_CHUNK),
        }
    }
}

impl Write for ArchiveSender {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        let taken = data.len().min(ARCHIVE_CHUNK - self.buffer.len());
        self.buffer.extend_from_slice(&data[..taken]);
        if self.buffer.len() == ARCHIVE_CHUNK {
            self.flush()?;
        }
        Ok(taken)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        let chunk = std::mem::replace(&mut self.buffer, Vec::with_capacity(ARCHIVE_CHUNK));
        self.sender
            .blocking_send(Ok(Bytes::from(chunk)))
            .map_err(|_| std::io::Error::from(std::io::ErrorKind::BrokenPipe))
    }
}

/// List the files under `archive_root` to put in an archive, leaving out
/// paths under `exclude`, and check them before the reply begins.
fn plan_archive_blocking(
    context_root: &Path,
    archive_root: &Path,
    exclude: &[PathBuf],
) -> Result<Vec<ArchiveEntry>, ServerError> {
    let mut directories = vec![(archive_root.to_path_buf(), PathBuf::new())];
    let mut paths_seen = 0usize;
    let mut total_bytes = 0u64;
    let mut entries = Vec::new();

    while let Some((directory, relative_directory)) = directories.pop() {
        let canonical = std::fs::canonicalize(&directory).map_err(|error| {
            ServerError::internal(format!("failed to resolve archive directory: {error}"))
        })?;
        if !canonical.starts_with(context_root) {
            return Err(ServerError::forbidden(
                "archive directory escapes the file context",
            ));
        }
        let metadata = std::fs::symlink_metadata(&directory).map_err(|error| {
            ServerError::internal(format!("failed to inspect archive directory: {error}"))
        })?;
        if metadata.file_type().is_symlink() || !metadata.is_dir() {
            return Err(ServerError::internal(
                "archive directory changed during traversal",
            ));
        }

        let mut children = std::fs::read_dir(&canonical)
            .map_err(|error| {
                ServerError::internal(format!("failed to read archive directory: {error}"))
            })?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| {
                ServerError::internal(format!("failed to read archive entry: {error}"))
            })?;
        children.sort_by_key(|entry| entry.file_name());
        let mut child_directories = Vec::new();

        for child in children {
            paths_seen += 1;
            if paths_seen > MAX_ARCHIVE_PATHS {
                return Err(archive_too_large(format!(
                    "archive contains more than {MAX_ARCHIVE_PATHS} filesystem entries"
                )));
            }
            let path = child.path();
            let relative = relative_directory.join(child.file_name());
            if exclude.iter().any(|path| relative.starts_with(path)) {
                continue;
            }
            let Some(metadata) = unless_removed(
                std::fs::symlink_metadata(&path),
                "failed to inspect archive entry",
            )?
            else {
                continue;
            };

            if metadata.file_type().is_symlink() {
                let target_metadata = match std::fs::metadata(&path) {
                    Ok(metadata) => metadata,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(error) => {
                        return Err(ServerError::internal(format!(
                            "failed to inspect archive symlink target: {error}"
                        )))
                    }
                };
                if target_metadata.is_dir() {
                    continue;
                }
                if !target_metadata.is_file() {
                    continue;
                }
                let target = std::fs::canonicalize(&path).map_err(|error| {
                    ServerError::internal(format!(
                        "failed to resolve archive symlink target: {error}"
                    ))
                })?;
                if !target.starts_with(context_root) {
                    return Err(ServerError::forbidden(
                        "archive file escapes the file context via symlink",
                    ));
                }
                total_bytes = total_bytes.saturating_add(target_metadata.len());
                if total_bytes > MAX_ARCHIVE_BYTES {
                    return Err(archive_too_large(format!(
                        "archive contents exceed {MAX_ARCHIVE_BYTES} bytes"
                    )));
                }
                entries.push(ArchiveEntry {
                    member_name: archive_member_name(&relative)?,
                    source: target,
                    metadata: target_metadata,
                });
            } else if metadata.is_dir() {
                child_directories.push((path, relative));
            } else if metadata.is_file() {
                let Some(canonical) = unless_removed(
                    std::fs::canonicalize(&path),
                    "failed to resolve archive file",
                )?
                else {
                    continue;
                };
                if !canonical.starts_with(context_root) {
                    return Err(ServerError::forbidden(
                        "archive file escapes the file context",
                    ));
                }
                total_bytes = total_bytes.saturating_add(metadata.len());
                if total_bytes > MAX_ARCHIVE_BYTES {
                    return Err(archive_too_large(format!(
                        "archive contents exceed {MAX_ARCHIVE_BYTES} bytes"
                    )));
                }
                entries.push(ArchiveEntry {
                    member_name: archive_member_name(&relative)?,
                    source: canonical,
                    metadata,
                });
            }
        }

        for child in child_directories.into_iter().rev() {
            directories.push(child);
        }
    }

    Ok(entries)
}

/// Write the planned files to `output` as a ZIP archive, in order and without
/// seeking back, so each file's sizes follow its data in a data descriptor.
/// Files that have disappeared since they were listed are left out, since
/// running experiments delete files.
fn write_archive_blocking<W: Write>(entries: &[ArchiveEntry], output: W) -> Result<W, ServerError> {
    let mut archive = ZipWriter::new_stream(output);
    let mut bytes_written = 0u64;
    for entry in entries {
        append_archive_file(&mut archive, entry, &mut bytes_written)?;
    }
    archive
        .finish()
        .map(StreamWriter::into_inner)
        .map_err(|error| ServerError::internal(format!("failed to finish archive: {error}")))
}

fn append_archive_file<W: Write + Seek>(
    archive: &mut ZipWriter<W>,
    entry: &ArchiveEntry,
    bytes_written: &mut u64,
) -> Result<(), ServerError> {
    let remaining = MAX_ARCHIVE_BYTES.saturating_sub(*bytes_written);

    let mut options =
        SimpleFileOptions::default().compression_method(compression_for(&entry.member_name));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        options = options.unix_permissions(entry.metadata.permissions().mode());
    }
    let Some(input) = open_archive_file(&entry.source)? else {
        return Ok(());
    };
    archive
        .start_file(entry.member_name.as_str(), options)
        .map_err(|error| ServerError::internal(format!("failed to add archive entry: {error}")))?;

    let copied = std::io::copy(&mut input.take(remaining + 1), archive)
        .map_err(|error| ServerError::internal(format!("failed to archive file: {error}")))?;
    if copied > remaining {
        return Err(archive_too_large(format!(
            "archive contents exceed {MAX_ARCHIVE_BYTES} bytes"
        )));
    }
    *bytes_written += copied;
    Ok(())
}

/// File name extensions of formats that are already compressed, whose
/// members are stored rather than deflated.
const STORED_EXTENSIONS: &[&str] = &[
    "tif", "tiff", "png", "jpg", "jpeg", "gif", "zip", "eds", "gz", "tgz", "bz2", "xz", "zst", "7z",
];

fn compression_for(member_name: &str) -> CompressionMethod {
    let stored = Path::new(member_name)
        .extension()
        .and_then(|extension| extension.to_str())
        .is_some_and(|extension| {
            STORED_EXTENSIONS
                .iter()
                .any(|stored| extension.eq_ignore_ascii_case(stored))
        });
    if stored {
        CompressionMethod::Stored
    } else {
        CompressionMethod::Deflated
    }
}

fn archive_member_name(path: &Path) -> Result<String, ServerError> {
    let mut parts = Vec::new();
    for component in path.components() {
        let Component::Normal(component) = component else {
            return Err(ServerError::internal("invalid physical archive path"));
        };
        let component = component.to_str().ok_or_else(|| {
            ServerError::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "unsupported_archive_path",
                "archive contains a non-UTF-8 file name",
            )
        })?;
        if component.contains('\\') {
            return Err(ServerError::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "unsupported_archive_path",
                "archive file names may not contain backslashes",
            ));
        }
        parts.push(component);
    }
    if parts.is_empty() {
        return Err(ServerError::internal("empty physical archive path"));
    }
    Ok(parts.join("/"))
}

/// Open a file for archiving, or return `None` if it no longer exists.
fn open_archive_file(path: &Path) -> Result<Option<std::fs::File>, ServerError> {
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW);
    }
    let Some(file) = unless_removed(options.open(path), "failed to open archive file")? else {
        return Ok(None);
    };
    let metadata = file.metadata().map_err(|error| {
        ServerError::internal(format!("failed to inspect open archive file: {error}"))
    })?;
    if !metadata.is_file() {
        return Err(ServerError::internal(
            "archive file changed during traversal",
        ));
    }
    Ok(Some(file))
}

fn archive_too_large(message: impl Into<String>) -> ServerError {
    ServerError::new(StatusCode::PAYLOAD_TOO_LARGE, "archive_too_large", message)
}

#[derive(Serialize)]
pub struct ListResponse {
    pub entries: Vec<ListEntryDto>,
}

/// Limits and message wording for one kind of bounded listing.
pub(crate) struct ListLimits {
    pub(crate) max_entries: usize,
    pub(crate) max_bytes: usize,
    pub(crate) entries_label: &'static str,
    pub(crate) bytes_label: &'static str,
}

const DIRECTORY_LIST: ListLimits = ListLimits {
    max_entries: MAX_LIST_PATHS,
    max_bytes: MAX_LIST_RESPONSE_BYTES,
    entries_label: "directory traversal",
    bytes_label: "directory listing",
};

pub(crate) struct ListBudget {
    limits: &'static ListLimits,
    visited: usize,
    response_bytes: usize,
}

impl ListBudget {
    /// `seed` is the size of the response envelope without entries.
    pub(crate) fn new(limits: &'static ListLimits, seed: usize) -> Self {
        Self {
            limits,
            visited: 0,
            response_bytes: seed,
        }
    }

    pub(crate) fn visit(&mut self) -> Result<(), ServerError> {
        self.visited += 1;
        if self.visited > self.limits.max_entries {
            return Err(listing_too_large(format!(
                "{} exceeds {} entries",
                self.limits.entries_label, self.limits.max_entries
            )));
        }
        Ok(())
    }

    pub(crate) fn add(&mut self, entry: &(impl Serialize + ?Sized)) -> Result<(), ServerError> {
        let bytes = serde_json::to_vec(entry)
            .map_err(|error| ServerError::internal(format!("failed to encode listing: {error}")))?
            .len();
        // One byte covers the comma between entries. This slightly
        // overestimates the first entry and keeps the final envelope bounded.
        self.response_bytes = self.response_bytes.saturating_add(bytes + 1);
        if self.response_bytes > self.limits.max_bytes {
            return Err(listing_too_large(format!(
                "{} exceeds {} bytes",
                self.limits.bytes_label, self.limits.max_bytes
            )));
        }
        Ok(())
    }
}

pub(crate) fn listing_too_large(message: impl Into<String>) -> ServerError {
    ServerError::new(StatusCode::PAYLOAD_TOO_LARGE, "listing_too_large", message)
}

/// A permit from `jobs`, or a retryable `listing_busy` error with `message`.
pub(crate) fn listing_permit(
    jobs: &'static Semaphore,
    message: &'static str,
) -> Result<tokio::sync::SemaphorePermit<'static>, ServerError> {
    jobs.try_acquire().map_err(|_| {
        ServerError::new(StatusCode::SERVICE_UNAVAILABLE, "listing_busy", message).retryable(true)
    })
}

fn listing_envelope(context: &str, rel: &str, entries: Vec<ListEntryDto>) -> Hal<ListResponse> {
    let context_encoded = encode_segment(context);
    let suffix = if rel.is_empty() {
        String::new()
    } else {
        format!("/{}", encode_rel_path(rel))
    };
    Hal::new(ListResponse { entries })
        .link(
            "self",
            format!("/api/v1/directories/{context_encoded}{suffix}"),
        )
        .link("index", "/api/v1")
        .link(
            "qs:archive",
            format!("/api/v1/archives/{context_encoded}{suffix}"),
        )
        .templated_link(
            "qs:file",
            format!("/api/v1/files/{context_encoded}{suffix}/{{+path}}"),
        )
}

#[derive(Debug, Default, Deserialize)]
pub struct ListQuery {
    pattern: Option<String>,
    #[serde(default)]
    recursive: bool,
}

pub async fn list_dir(
    State(state): State<AppState>,
    AxumPath((context, rel)): AxumPath<(String, String)>,
    Query(query): Query<ListQuery>,
) -> Result<Response, ServerError> {
    list_dir_at(&state, &context, &rel, query).await
}

pub async fn list_context_root(
    State(state): State<AppState>,
    AxumPath(context): AxumPath<String>,
    Query(query): Query<ListQuery>,
) -> Result<Response, ServerError> {
    list_dir_at(&state, &context, "", query).await
}

async fn list_dir_at(
    state: &AppState,
    context: &str,
    rel: &str,
    query: ListQuery,
) -> Result<Response, ServerError> {
    let context_root = state.context_root(context)?.to_path_buf();
    let root = resolve_under_root(&context_root, rel).await?;
    let metadata = tokio::fs::metadata(&root)
        .await
        .map_err(|_| ServerError::not_found("file not found"))?;
    if metadata.is_file() {
        let entries = file_entry(root, metadata).await?.into_iter().collect();
        return Ok(listing_envelope(context, rel, entries).into_response());
    }
    if !metadata.is_dir() {
        return Err(ServerError::bad_request("not a directory"));
    }

    let pattern_text = query.pattern.as_deref().unwrap_or("*");
    validate_pattern(pattern_text)?;
    let pattern = Pattern::new(pattern_text)
        .map_err(|error| ServerError::bad_request(format!("invalid glob pattern: {error}")))?;
    let walk_descendants = query.recursive || pattern_text.contains('/');
    let permit = listing_permit(&LIST_JOBS, "too many directory listings are active")?;
    let seed = serde_json::to_vec(&listing_envelope(context, rel, Vec::new()))
        .map_err(|error| {
            ServerError::internal(format!("failed to measure listing envelope: {error}"))
        })?
        .len();
    let state = state.clone();
    let context = context.to_string();
    let rel = rel.to_string();
    let entries = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let mut entries = BTreeMap::new();
        let mut visiting = HashSet::new();
        let mut budget = ListBudget::new(&DIRECTORY_LIST, seed);
        collect_entries(
            &state,
            &context,
            &context_root,
            &root,
            "",
            query.recursive,
            walk_descendants,
            &pattern,
            0,
            &mut visiting,
            &mut entries,
            &mut budget,
        )?;
        Ok::<_, ServerError>((context, rel, entries))
    })
    .await
    .map_err(|error| ServerError::internal(format!("directory listing task failed: {error}")))??;
    let (context, rel, entries) = entries;
    Ok(listing_envelope(&context, &rel, entries.into_values().collect()).into_response())
}

/// The entry for a listing of a regular file: the file itself, with an
/// empty relative path, as `FILE:LIST?` lists a file path.  Hidden files
/// are left out, as in directory listings.
async fn file_entry(
    path: PathBuf,
    metadata: std::fs::Metadata,
) -> Result<Option<ListEntryDto>, ServerError> {
    let Some(name) = path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
    else {
        return Ok(None);
    };
    if name.starts_with('.') {
        return Ok(None);
    }
    let sections = path.with_file_name(".attributes");
    let attributes = tokio::task::spawn_blocking(move || read_attribute_sections(&sections))
        .await
        .map_err(|error| ServerError::internal(format!("file listing task failed: {error}")))??
        .remove(&name)
        .unwrap_or_default();
    Ok(Some(entry_from_metadata(
        String::new(),
        "file",
        &metadata,
        attributes,
    )))
}

#[allow(clippy::too_many_arguments)]
fn collect_entries(
    state: &AppState,
    context: &str,
    context_root: &Path,
    directory: &Path,
    logical_prefix: &str,
    recursive: bool,
    walk_descendants: bool,
    pattern: &Pattern,
    depth: usize,
    visiting: &mut HashSet<String>,
    output: &mut BTreeMap<String, ListEntryDto>,
    budget: &mut ListBudget,
) -> Result<(), ServerError> {
    if depth > MAX_LIST_DEPTH {
        return Err(listing_too_large(format!(
            "directory traversal exceeds {MAX_LIST_DEPTH} levels"
        )));
    }
    let canonical = std::fs::canonicalize(directory)
        .map_err(|_| ServerError::not_found("directory not found"))?;
    if !canonical.starts_with(context_root) {
        return Err(ServerError::forbidden(
            "directory escapes the file root via symlink",
        ));
    }
    let visit_key = format!("{}:{}", context.to_ascii_lowercase(), canonical.display());
    if !visiting.insert(visit_key.clone()) {
        return Ok(());
    }

    let result = (|| {
        let mut children = Vec::new();
        for child in std::fs::read_dir(&canonical)
            .map_err(|error| ServerError::internal(format!("failed to read directory: {error}")))?
        {
            budget.visit()?;
            children.push(child.map_err(|error| {
                ServerError::internal(format!("failed to read directory entry: {error}"))
            })?);
        }
        children.sort_by_key(|entry| entry.file_name());
        let file_attributes = read_attribute_sections(&canonical.join(".attributes"))?;

        for child in children {
            let name = child.file_name().to_string_lossy().into_owned();
            if name.starts_with('.') {
                continue;
            }
            let path = child.path();
            let Some(metadata) = unless_removed(
                std::fs::metadata(&path),
                "failed to inspect directory entry",
            )?
            else {
                continue;
            };
            if child.file_type().is_ok_and(|kind| kind.is_symlink()) {
                let target = std::fs::canonicalize(&path).map_err(|error| {
                    ServerError::internal(format!("failed to resolve directory symlink: {error}"))
                })?;
                if !target.starts_with(context_root) {
                    return Err(ServerError::forbidden(
                        "directory entry escapes the file root via symlink",
                    ));
                }
            }
            if !metadata.is_file() && !metadata.is_dir() {
                continue;
            }
            let attributes = if metadata.is_file() {
                file_attributes.get(&name).cloned().unwrap_or_default()
            } else {
                read_attributes(&path)?
            };
            let relative = join_relative(logical_prefix, &name);
            let matches = pattern.matches_with(
                &relative,
                MatchOptions {
                    case_sensitive: true,
                    require_literal_separator: !recursive,
                    require_literal_leading_dot: true,
                },
            );
            if matches && (!recursive || metadata.is_file()) && !output.contains_key(&relative) {
                let entry = entry_from_metadata(
                    relative.clone(),
                    if metadata.is_dir() { "folder" } else { "file" },
                    &metadata,
                    attributes,
                );
                budget.add(&entry)?;
                output.insert(relative.clone(), entry);
            }
            if metadata.is_dir() && walk_descendants {
                collect_entries(
                    state,
                    context,
                    context_root,
                    &path,
                    &relative,
                    recursive,
                    walk_descendants,
                    pattern,
                    depth + 1,
                    visiting,
                    output,
                    budget,
                )?;
            }
        }

        let shadows = canonical.join(".shadows");
        if shadows.is_file() {
            let contents = read_bounded_text(&shadows, "shadow metadata")?.unwrap_or_default();
            for target in contents
                .lines()
                .map(str::trim)
                .filter(|line| !line.is_empty())
            {
                budget.visit()?;
                let (target_context, target_rel) = target
                    .split_once(':')
                    .map_or(("default", target), |(context, rel)| (context, rel));
                let Some(target_root) = state.contexts.get(&target_context.to_ascii_lowercase())
                else {
                    return Err(ServerError::new(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "unsupported_shadow_target",
                        format!("shadow references unsupported context {target_context:?}"),
                    ));
                };
                let safe = safe_relative(target_rel)?;
                let target_path = target_root.join(safe);
                let target_path = std::fs::canonicalize(&target_path).map_err(|_| {
                    ServerError::new(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "unsupported_shadow_target",
                        format!("shadow target {target:?} is unavailable"),
                    )
                })?;
                if !target_path.starts_with(target_root) || !target_path.is_dir() {
                    return Err(ServerError::new(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        "unsupported_shadow_target",
                        format!("shadow target {target:?} is not a supported directory"),
                    ));
                }
                collect_entries(
                    state,
                    target_context,
                    target_root,
                    &target_path,
                    logical_prefix,
                    recursive,
                    walk_descendants,
                    pattern,
                    depth + 1,
                    visiting,
                    output,
                    budget,
                )?;
            }
        }
        Ok(())
    })();
    visiting.remove(&visit_key);
    result
}

fn validate_pattern(pattern: &str) -> Result<(), ServerError> {
    if pattern.starts_with('/')
        || pattern.contains('\\')
        || pattern.contains('\0')
        || pattern.split('/').any(|part| part == "..")
    {
        return Err(ServerError::forbidden(
            "glob pattern escapes the listed directory",
        ));
    }
    Ok(())
}

fn join_relative(prefix: &str, name: &str) -> String {
    if prefix.is_empty() {
        name.to_string()
    } else {
        format!("{prefix}/{name}")
    }
}

fn entry_from_metadata(
    path: String,
    kind: &str,
    metadata: &std::fs::Metadata,
    attributes: BTreeMap<String, Value>,
) -> ListEntryDto {
    let (atime, mtime, ctime) = metadata_times(metadata);
    ListEntryDto {
        path,
        kind: kind.to_string(),
        size: metadata.len(),
        mtime,
        atime,
        ctime,
        attributes,
    }
}

#[cfg(unix)]
fn metadata_times(metadata: &std::fs::Metadata) -> (f64, f64, f64) {
    use std::os::unix::fs::MetadataExt;
    let time = |seconds: i64, nanos: i64| seconds as f64 + nanos as f64 / 1_000_000_000.0;
    (
        time(metadata.atime(), metadata.atime_nsec()),
        time(metadata.mtime(), metadata.mtime_nsec()),
        time(metadata.ctime(), metadata.ctime_nsec()),
    )
}

#[cfg(not(unix))]
fn metadata_times(metadata: &std::fs::Metadata) -> (f64, f64, f64) {
    let seconds = |value: Result<SystemTime, std::io::Error>| {
        value
            .ok()
            .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
            .map(|duration| duration.as_secs_f64())
            .unwrap_or(0.0)
    };
    (
        seconds(metadata.accessed()),
        seconds(metadata.modified()),
        seconds(metadata.created()),
    )
}

/// Read `[.]` directory and named file sections from `.attributes`.
pub(crate) fn read_attributes(path: &Path) -> Result<BTreeMap<String, Value>, ServerError> {
    let (attribute_path, wanted_section) = if path.is_dir() {
        (path.join(".attributes"), ".".to_string())
    } else {
        let Some(parent) = path.parent() else {
            return Ok(BTreeMap::new());
        };
        let Some(name) = path.file_name() else {
            return Ok(BTreeMap::new());
        };
        (
            parent.join(".attributes"),
            name.to_string_lossy().into_owned(),
        )
    };
    let mut sections = read_attribute_sections(&attribute_path)?;
    Ok(sections.remove(&wanted_section).unwrap_or_default())
}

fn read_bounded_text(path: &Path, display_name: &str) -> Result<Option<String>, ServerError> {
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(ServerError::internal(format!(
                "failed to read {display_name}: {error}"
            )))
        }
    };
    let mut bytes = Vec::new();
    file.take((MAX_DIRECTORY_METADATA_BYTES + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|error| {
            ServerError::internal(format!("failed to read {display_name}: {error}"))
        })?;
    if bytes.len() > MAX_DIRECTORY_METADATA_BYTES {
        return Err(ServerError::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            "metadata_too_large",
            format!("{display_name} exceeds {MAX_DIRECTORY_METADATA_BYTES} bytes"),
        ));
    }
    String::from_utf8(bytes)
        .map(Some)
        .map_err(|_| ServerError::internal(format!("{display_name} is not UTF-8")))
}

fn read_attribute_sections(
    path: &Path,
) -> Result<BTreeMap<String, BTreeMap<String, Value>>, ServerError> {
    let Some(contents) = read_bounded_text(path, "file attributes")? else {
        return Ok(BTreeMap::new());
    };
    let mut current_section = String::new();
    let mut sections: BTreeMap<String, BTreeMap<String, Value>> = BTreeMap::new();
    for line in contents.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if let Some(section) = line
            .strip_prefix('[')
            .and_then(|line| line.strip_suffix(']'))
        {
            current_section = section.trim().to_string();
            continue;
        }
        if current_section.is_empty() {
            continue;
        }
        let Some((key, raw_value)) = line.split_once('=').or_else(|| line.split_once(':')) else {
            continue;
        };
        let raw_value = raw_value.trim();
        let value = if raw_value.eq_ignore_ascii_case("true") {
            Value::Bool(true)
        } else if raw_value.eq_ignore_ascii_case("false") {
            Value::Bool(false)
        } else {
            Value::String(raw_value.to_string())
        };
        sections
            .entry(current_section.clone())
            .or_default()
            .insert(key.trim().to_ascii_lowercase(), value);
    }
    Ok(sections)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::unit_test_state;
    use axum::body::to_bytes;
    use axum::http::StatusCode;

    #[test]
    fn range_full_when_no_bytes_prefix() {
        assert_eq!(parse_range("something", 1000), RangeResult::Ignore);
    }

    #[test]
    fn range_start_end() {
        assert_eq!(
            parse_range("bytes=0-99", 1000),
            RangeResult::Satisfiable { start: 0, end: 99 }
        );
    }

    #[test]
    fn range_open_ended() {
        assert_eq!(
            parse_range("bytes=100-", 1000),
            RangeResult::Satisfiable {
                start: 100,
                end: 999
            }
        );
    }

    #[test]
    fn range_suffix() {
        assert_eq!(
            parse_range("bytes=-100", 1000),
            RangeResult::Satisfiable {
                start: 900,
                end: 999
            }
        );
    }

    #[test]
    fn range_suffix_larger_than_file() {
        assert_eq!(
            parse_range("bytes=-5000", 1000),
            RangeResult::Satisfiable { start: 0, end: 999 }
        );
    }

    #[test]
    fn range_end_clamped_to_size() {
        assert_eq!(
            parse_range("bytes=500-100000", 1000),
            RangeResult::Satisfiable {
                start: 500,
                end: 999
            }
        );
    }

    #[test]
    fn range_start_past_end_unsatisfiable() {
        assert_eq!(parse_range("bytes=1000-", 1000), RangeResult::Unsatisfiable);
        assert_eq!(
            parse_range("bytes=1500-2000", 1000),
            RangeResult::Unsatisfiable
        );
    }

    #[test]
    fn range_zero_suffix_unsatisfiable() {
        assert_eq!(parse_range("bytes=-0", 1000), RangeResult::Unsatisfiable);
    }

    #[test]
    fn range_malformed_ignored() {
        assert_eq!(parse_range("bytes=abc-def", 1000), RangeResult::Ignore);
        assert_eq!(parse_range("bytes=200-100", 1000), RangeResult::Ignore);
        assert_eq!(parse_range("bytes=0-99,200-299", 1000), RangeResult::Ignore);
    }

    #[test]
    fn range_empty_file() {
        assert_eq!(parse_range("bytes=0-", 0), RangeResult::Unsatisfiable);
    }

    #[test]
    fn compressed_formats_are_stored() {
        for name in ["a/S01_C001.tiff", "b.TIF", "run.eds", "x.png", "y.tar.gz"] {
            assert_eq!(compression_for(name), CompressionMethod::Stored, "{name}");
        }
        for name in ["messages.log", "tiff", "a.tiff/b.xml", "c"] {
            assert_eq!(compression_for(name), CompressionMethod::Deflated, "{name}");
        }
    }

    #[test]
    fn etag_format() {
        let t = UNIX_EPOCH + std::time::Duration::from_nanos(123);
        assert_eq!(etag(42, Some(t)), "\"42-123\"");
        assert_eq!(etag(42, None), "\"42-0\"");
    }

    #[test]
    fn if_range_accepts_only_the_current_strong_etag_or_exact_date() {
        let modified = UNIX_EPOCH + std::time::Duration::from_millis(1_700_000_000_250);
        let current = etag(10, Some(modified));
        let check = |value: &str| {
            if_range_matches(
                &HeaderValue::from_str(value).unwrap(),
                &current,
                Some(modified),
            )
        };
        assert!(check(&current));
        assert!(!check("\"10-1\""));
        assert!(!check(&format!("W/{current}")));
        assert!(check(&httpdate::fmt_http_date(modified)));
        let earlier = modified - std::time::Duration::from_secs(1);
        assert!(!check(&httpdate::fmt_http_date(earlier)));
        assert!(!check("not a date"));
    }

    #[tokio::test]
    async fn if_range_mismatch_serves_the_whole_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data.bin");
        tokio::fs::write(&path, b"0123456789").await.unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(header::RANGE, HeaderValue::from_static("bytes=4-"));

        let file = open_file(&path).await.unwrap();
        let first = response_for_file(file, Method::GET, &headers, None)
            .await
            .unwrap();
        assert_eq!(first.status(), StatusCode::PARTIAL_CONTENT);
        let current = first.headers()[header::ETAG].clone();

        headers.insert(header::IF_RANGE, current);
        let file = open_file(&path).await.unwrap();
        let matched = response_for_file(file, Method::GET, &headers, None)
            .await
            .unwrap();
        assert_eq!(matched.status(), StatusCode::PARTIAL_CONTENT);
        let body = to_bytes(matched.into_body(), 64).await.unwrap();
        assert_eq!(&body[..], b"456789");

        headers.insert(header::IF_RANGE, HeaderValue::from_static("\"10-1\""));
        let file = open_file(&path).await.unwrap();
        let changed = response_for_file(file, Method::GET, &headers, None)
            .await
            .unwrap();
        assert_eq!(changed.status(), StatusCode::OK);
        assert!(!changed.headers().contains_key(header::CONTENT_RANGE));
        let body = to_bytes(changed.into_body(), 64).await.unwrap();
        assert_eq!(&body[..], b"0123456789");
    }

    #[test]
    fn metadata_failure_after_atomic_install_has_unknown_outcome() {
        let error = post_install_metadata_error(std::io::Error::other("metadata unavailable"));
        assert_eq!(error.outcome, "unknown");
    }

    #[test]
    fn listing_envelope_seed_keeps_the_budget_an_overestimate() {
        let entry = ListEntryDto {
            path: "run one/data.bin".to_string(),
            kind: "file".to_string(),
            size: 5,
            mtime: 1.5,
            atime: 1.5,
            ctime: 1.5,
            attributes: BTreeMap::new(),
        };
        let seed = serde_json::to_vec(&listing_envelope("logs", "sub dir", Vec::new()))
            .unwrap()
            .len();
        let mut budget = ListBudget::new(&DIRECTORY_LIST, seed);
        budget.visit().unwrap();
        budget.add(&entry).unwrap();
        let actual = serde_json::to_vec(&listing_envelope("logs", "sub dir", vec![entry]))
            .unwrap()
            .len();
        assert!(budget.response_bytes >= actual);
    }

    #[test]
    fn listing_budget_rejects_excess_work_and_output() {
        let mut traversal = ListBudget::new(&DIRECTORY_LIST, 0);
        traversal.visited = MAX_LIST_PATHS;
        let error = traversal.visit().unwrap_err();
        assert_eq!(error.status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(error.code, "listing_too_large");
        assert_eq!(error.message, "directory traversal exceeds 20000 entries");

        let mut response = ListBudget::new(&DIRECTORY_LIST, MAX_LIST_RESPONSE_BYTES);
        let entry = ListEntryDto {
            path: "x".to_string(),
            kind: "file".to_string(),
            size: 0,
            mtime: 0.0,
            atime: 0.0,
            ctime: 0.0,
            attributes: BTreeMap::new(),
        };
        let error = response.add(&entry).unwrap_err();
        assert_eq!(error.status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(error.code, "listing_too_large");
        assert_eq!(error.message, "directory listing exceeds 16777216 bytes");
    }

    #[test]
    fn oversized_directory_metadata_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join(".attributes"),
            vec![b'a'; MAX_DIRECTORY_METADATA_BYTES + 1],
        )
        .unwrap();

        let error = read_attributes(dir.path()).unwrap_err();
        assert_eq!(error.status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(error.code, "metadata_too_large");
    }

    #[tokio::test]
    async fn response_uses_the_open_file_and_captured_size() {
        use tokio::io::AsyncWriteExt;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data.bin");
        let moved = dir.path().join("opened.bin");
        tokio::fs::write(&path, b"old").await.unwrap();
        let file = open_file(&path).await.unwrap();
        let response = response_for_file(file, Method::GET, &HeaderMap::new(), None)
            .await
            .unwrap();

        tokio::fs::rename(&path, &moved).await.unwrap();
        tokio::fs::write(&path, b"replacement").await.unwrap();
        let mut opened = tokio::fs::OpenOptions::new()
            .append(true)
            .open(&moved)
            .await
            .unwrap();
        opened.write_all(b"-grew").await.unwrap();
        opened.flush().await.unwrap();

        assert_eq!(response.headers()[header::CONTENT_LENGTH], "3");
        let body = to_bytes(response.into_body(), 64).await.unwrap();
        assert_eq!(&body[..], b"old");
    }

    #[tokio::test]
    async fn a_directory_is_not_found_as_a_file() {
        let dir = tempfile::tempdir().unwrap();
        let folder = dir.path().join("run");
        tokio::fs::create_dir(&folder).await.unwrap();
        let file = open_file(&folder).await.unwrap();
        for method in [Method::GET, Method::HEAD] {
            let file = file.try_clone().await.unwrap();
            let error = response_for_file(file, method, &HeaderMap::new(), None)
                .await
                .unwrap_err();
            assert_eq!(error.status, StatusCode::NOT_FOUND);
            assert_eq!(error.code, "not_found");
        }
    }

    #[tokio::test]
    async fn bounded_file_rejects_oversize_before_streaming() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("large.eds");
        let file = std::fs::File::create(&path).unwrap();
        file.set_len(5).unwrap();

        let error = serve_bounded_file(&path, 4, "application/zip")
            .await
            .unwrap_err();

        assert_eq!(error.status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(error.code, "file_too_large");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn open_file_does_not_follow_a_final_symlink() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("target.bin");
        let link = dir.path().join("link.bin");
        tokio::fs::write(&target, b"data").await.unwrap();
        std::os::unix::fs::symlink(&target, &link).unwrap();

        assert!(open_file(&link).await.is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn upload_temp_creation_does_not_follow_an_existing_symlink() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("outside.bin");
        let link = dir.path().join("upload.tmp");
        tokio::fs::write(&target, b"unchanged").await.unwrap();
        std::os::unix::fs::symlink(&target, &link).unwrap();

        let error = open_upload_temp(&link).await.unwrap_err();

        assert_eq!(error.kind(), std::io::ErrorKind::AlreadyExists);
        assert_eq!(tokio::fs::read(&target).await.unwrap(), b"unchanged");
    }

    #[tokio::test]
    async fn concurrent_if_match_uploads_do_not_both_commit() {
        let (dir, root) = tmp_root().await;
        let path = root.join("race.bin");
        tokio::fs::write(&path, b"initial").await.unwrap();
        let metadata = tokio::fs::metadata(&path).await.unwrap();
        let expected = etag(metadata.len(), metadata.modified().ok());
        let state = unit_test_state(&root);
        let held = state.filesystem_transaction.lock().await;

        let upload = |body: &'static [u8]| {
            let state = state.clone();
            let expected = expected.clone();
            tokio::spawn(async move {
                let mut headers = HeaderMap::new();
                headers.insert(header::IF_MATCH, HeaderValue::from_str(&expected).unwrap());
                put_file(
                    State(state),
                    Extension(Principal {
                        name: "test".to_string(),
                        role: Role::Controller,
                    }),
                    AxumPath(("default".to_string(), "race.bin".to_string())),
                    headers,
                    Bytes::from_static(body),
                )
                .await
                .map(|response| response.status())
                .map_err(|error| error.status)
            })
        };
        let first = upload(b"first replacement");
        let second = upload(b"second replacement");
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        drop(held);

        let results = [first.await.unwrap(), second.await.unwrap()];
        assert_eq!(
            results
                .iter()
                .filter(|result| **result == Ok(StatusCode::OK))
                .count(),
            1
        );
        assert_eq!(
            results
                .iter()
                .filter(|result| **result == Err(StatusCode::CONFLICT))
                .count(),
            1
        );
        drop(dir);
    }

    #[tokio::test]
    async fn hidden_attribute_is_metadata_not_a_listing_filter() {
        let (dir, root) = tmp_root().await;
        let logs = root.join("logs");
        tokio::fs::create_dir(&logs).await.unwrap();
        tokio::fs::write(logs.join("visible.txt"), b"data")
            .await
            .unwrap();
        tokio::fs::write(logs.join(".attributes"), b"[visible.txt]\nhidden=true\n")
            .await
            .unwrap();
        let state = unit_test_state(&root);

        let response = list_dir_at(&state, "logs", "", ListQuery::default())
            .await
            .unwrap();
        let body = to_bytes(response.into_body(), 4096).await.unwrap();
        let listing: serde_json::Value = serde_json::from_slice(&body).unwrap();

        assert_eq!(listing["entries"][0]["path"], "visible.txt");
        assert_eq!(listing["entries"][0]["attributes"]["hidden"], true);
        drop(dir);
    }

    async fn tmp_root() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let root = tokio::fs::canonicalize(dir.path()).await.unwrap();
        (dir, root)
    }

    #[tokio::test]
    async fn resolve_valid_file() {
        let (_dir, root) = tmp_root().await;
        tokio::fs::write(root.join("data.bin"), b"hello")
            .await
            .unwrap();
        let p = resolve_under_root(&root, "data.bin").await.unwrap();
        assert_eq!(p, root.join("data.bin"));
    }

    #[tokio::test]
    async fn resolve_valid_nested_file() {
        let (_dir, root) = tmp_root().await;
        tokio::fs::create_dir_all(root.join("a/b")).await.unwrap();
        tokio::fs::write(root.join("a/b/c.bin"), b"x")
            .await
            .unwrap();
        let p = resolve_under_root(&root, "a/b/c.bin").await.unwrap();
        assert_eq!(p, root.join("a/b/c.bin"));
    }

    #[tokio::test]
    async fn resolve_rejects_parent_traversal() {
        let (_dir, root) = tmp_root().await;
        let e = resolve_under_root(&root, "../secret").await.unwrap_err();
        assert_eq!(e.status, StatusCode::FORBIDDEN);
        let e = resolve_under_root(&root, "a/../../secret")
            .await
            .unwrap_err();
        assert_eq!(e.status, StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn resolve_rejects_absolute() {
        let (_dir, root) = tmp_root().await;
        let e = resolve_under_root(&root, "/etc/passwd").await.unwrap_err();
        assert_eq!(e.status, StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn resolve_missing_is_not_found() {
        let (_dir, root) = tmp_root().await;
        let e = resolve_under_root(&root, "nope.bin").await.unwrap_err();
        assert_eq!(e.status, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn write_target_creates_parents_and_splits_name() {
        let (_dir, root) = tmp_root().await;
        let (parent, name) = resolve_write_target(&root, "a/b/c.xml").await.unwrap();
        assert_eq!(parent, root.join("a/b"));
        assert_eq!(name, std::ffi::OsStr::new("c.xml"));
        assert!(parent.is_dir());
    }

    #[tokio::test]
    async fn write_target_top_level_name() {
        let (_dir, root) = tmp_root().await;
        let (parent, name) = resolve_write_target(&root, "c.xml").await.unwrap();
        assert_eq!(parent, root);
        assert_eq!(name, std::ffi::OsStr::new("c.xml"));
    }

    #[tokio::test]
    async fn write_target_rejects_traversal_and_absolute() {
        let (_dir, root) = tmp_root().await;
        assert_eq!(
            resolve_write_target(&root, "../x")
                .await
                .unwrap_err()
                .status,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            resolve_write_target(&root, "a/../../x")
                .await
                .unwrap_err()
                .status,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            resolve_write_target(&root, "/etc/passwd")
                .await
                .unwrap_err()
                .status,
            StatusCode::FORBIDDEN
        );
    }

    #[tokio::test]
    async fn write_target_no_filename_is_bad_request() {
        let (_dir, root) = tmp_root().await;
        assert_eq!(
            resolve_write_target(&root, ".").await.unwrap_err().status,
            StatusCode::BAD_REQUEST
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn write_target_rejects_symlink_before_creating_outside_root() {
        let (_dir, root) = tmp_root().await;
        let outside = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(outside.path(), root.join("outside")).unwrap();

        let err = resolve_write_target(&root, "outside/new/dir/file.bin")
            .await
            .unwrap_err();
        assert_eq!(err.status, StatusCode::FORBIDDEN);
        assert!(!outside.path().join("new").exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn resolve_rejects_symlink_escape() {
        let (_dir, root) = tmp_root().await;
        let outside = tempfile::tempdir().unwrap();
        tokio::fs::write(outside.path().join("secret"), b"s")
            .await
            .unwrap();
        std::os::unix::fs::symlink(outside.path().join("secret"), root.join("link")).unwrap();
        let e = resolve_under_root(&root, "link").await.unwrap_err();
        assert_eq!(e.status, StatusCode::FORBIDDEN);
    }

    #[cfg(unix)]
    #[test]
    fn archive_builder_rejects_file_symlink_escape() {
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(outside.path().join("secret"), b"secret").unwrap();
        std::os::unix::fs::symlink(outside.path().join("secret"), root.path().join("escape"))
            .unwrap();
        let root = std::fs::canonicalize(root.path()).unwrap();

        let error = plan_archive_blocking(&root, &root, &[]).unwrap_err();
        assert_eq!(error.status, StatusCode::FORBIDDEN);
    }

    fn archive_names(root: &Path, exclude: &[PathBuf]) -> Vec<String> {
        let entries = plan_archive_blocking(root, root, exclude).unwrap();
        let output = write_archive_blocking(&entries, std::io::Cursor::new(Vec::new())).unwrap();
        let mut zip = zip::ZipArchive::new(output).unwrap();
        let mut names: Vec<String> = (0..zip.len())
            .map(|index| zip.by_index(index).unwrap().name().unwrap().to_string())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn archive_builder_leaves_out_excluded_paths() {
        let root = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(root.path()).unwrap();
        for path in [
            "experiment.xml",
            "apldbio/sds/filter/S01_C001_filterdata.xml",
            "apldbio/sds/images/S01_C001.tiff",
            "apldbio/sds/images/nested/S01_C002.tiff",
            "apldbio/sds/images2/S01_C003.tiff",
        ] {
            let path = root.join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, b"data").unwrap();
        }

        let query = vec![
            ("exclude".to_string(), "apldbio/sds/images/".to_string()),
            ("exclude".to_string(), "experiment.xml".to_string()),
            ("other".to_string(), "ignored".to_string()),
        ];
        let exclude = archive_exclusions(&query).unwrap();
        let names = archive_names(&root, &exclude);
        assert_eq!(
            names,
            [
                "apldbio/sds/filter/S01_C001_filterdata.xml",
                "apldbio/sds/images2/S01_C003.tiff",
            ]
        );
    }

    #[test]
    fn archive_exclusions_reject_escaping_empty_and_excess_paths() {
        for path in ["../other", "/abs", "a/../../b"] {
            let query = vec![("exclude".to_string(), path.to_string())];
            assert_eq!(
                archive_exclusions(&query).unwrap_err().status,
                StatusCode::FORBIDDEN,
                "{path}"
            );
        }
        for path in ["", "."] {
            let query = vec![("exclude".to_string(), path.to_string())];
            assert_eq!(
                archive_exclusions(&query).unwrap_err().status,
                StatusCode::BAD_REQUEST,
                "{path:?}"
            );
        }
        let query: Vec<_> = (0..=MAX_ARCHIVE_EXCLUSIONS)
            .map(|index| ("exclude".to_string(), format!("p{index}")))
            .collect();
        assert_eq!(
            archive_exclusions(&query).unwrap_err().status,
            StatusCode::BAD_REQUEST
        );
    }

    #[test]
    fn archive_writer_skips_a_file_removed_after_it_is_listed() {
        let root = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(root.path()).unwrap();
        std::fs::write(root.join("kept.xml"), b"kept").unwrap();
        std::fs::write(root.join("removed.tiff"), b"gone").unwrap();
        let entries = plan_archive_blocking(&root, &root, &[]).unwrap();
        assert_eq!(entries.len(), 2);
        std::fs::remove_file(root.join("removed.tiff")).unwrap();

        let output = write_archive_blocking(&entries, std::io::Cursor::new(Vec::new())).unwrap();
        let mut zip = zip::ZipArchive::new(output).unwrap();
        assert_eq!(zip.len(), 1);
        assert_eq!(zip.by_index(0).unwrap().name().unwrap(), "kept.xml");
    }

    /// Data that deflate cannot shrink, so an archive member spans many chunks.
    fn incompressible(len: usize) -> Vec<u8> {
        let mut state = 0x2545_f491_4f6c_dd1du64;
        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            })
            .collect()
    }

    #[test]
    fn archive_is_sent_in_bounded_chunks_while_it_is_written() {
        let root = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(root.path()).unwrap();
        let large = incompressible(5 * ARCHIVE_CHUNK + 123);
        std::fs::write(root.join("large.tiff"), &large).unwrap();
        std::fs::write(root.join("small.xml"), b"small").unwrap();
        let entries = plan_archive_blocking(&root, &root, &[]).unwrap();

        // With room for one chunk, the writer cannot finish before the
        // chunks are taken.
        let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
        let writer = std::thread::spawn(move || {
            let mut output = write_archive_blocking(&entries, ArchiveSender::new(sender)).unwrap();
            output.flush().unwrap();
        });
        let mut chunks = Vec::new();
        while let Some(chunk) = receiver.blocking_recv() {
            chunks.push(chunk.unwrap());
        }
        writer.join().unwrap();

        assert!(chunks.len() > 5);
        assert!(chunks.iter().all(|chunk| chunk.len() <= ARCHIVE_CHUNK));
        let bytes = chunks.concat();
        // The first local header has general purpose flag bit 3 set: sizes
        // follow the data in a data descriptor.
        assert_eq!(&bytes[..4], b"PK\x03\x04");
        assert_ne!(bytes[6] & 0x08, 0);
        let mut zip = zip::ZipArchive::new(std::io::Cursor::new(bytes)).unwrap();
        assert_eq!(zip.len(), 2);
        let mut contents = Vec::new();
        zip.by_name("large.tiff")
            .unwrap()
            .read_to_end(&mut contents)
            .unwrap();
        assert_eq!(contents, large);
    }

    #[test]
    fn archive_writing_stops_when_the_receiver_is_gone() {
        let root = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(root.path()).unwrap();
        std::fs::write(root.join("f.tiff"), incompressible(3 * ARCHIVE_CHUNK)).unwrap();
        let entries = plan_archive_blocking(&root, &root, &[]).unwrap();
        let (sender, receiver) = tokio::sync::mpsc::channel(1);
        drop(receiver);
        assert!(write_archive_blocking(&entries, ArchiveSender::new(sender)).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn archive_builder_skips_a_dangling_symlink() {
        let root = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(root.path()).unwrap();
        std::fs::write(root.join("kept.xml"), b"kept").unwrap();
        std::os::unix::fs::symlink(root.join("missing.tiff"), root.join("link.tiff")).unwrap();
        let names = archive_names(&root, &[]);
        assert_eq!(names, ["kept.xml"]);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn listing_skips_a_dangling_symlink() {
        let (dir, root) = tmp_root().await;
        let logs = root.join("logs");
        tokio::fs::create_dir(&logs).await.unwrap();
        tokio::fs::write(logs.join("kept.xml"), b"kept")
            .await
            .unwrap();
        std::os::unix::fs::symlink(logs.join("missing.tiff"), logs.join("link.tiff")).unwrap();
        let state = unit_test_state(&root);

        let response = list_dir_at(&state, "logs", "", ListQuery::default())
            .await
            .unwrap();
        let body = to_bytes(response.into_body(), 4096).await.unwrap();
        let listing: serde_json::Value = serde_json::from_slice(&body).unwrap();

        let entries = listing["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0]["path"], "kept.xml");
        drop(dir);
    }
}
