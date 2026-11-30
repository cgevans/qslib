use crate::config::connect_direct;
use std::future::Future;
use std::io::{self, Write};
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;

use anyhow::{Context, Result, anyhow};
use chrono::{SecondsFormat, Utc};
use log::{debug, error, info, warn};
use qslib::com::QSConnection;
use qslib::commands::{AccessLevel, AccessLevelSet, CommandBuilder};
use qslib::parser::{LogMessage, OkResponse, Value, quote_string_if_needed};
use qslib::server_client::ServerClient;
use serde::Serialize;
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;
use tokio::task::JoinSet;
use tokio::time::Duration;
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;
use tokio_stream::{StreamExt, StreamMap, wrappers::BroadcastStream};
use tokio_util::sync::CancellationToken;

const IMAGE_SUBDIRECTORY: &str = "apldbio/sds/images";
const MANIFEST_FILENAME: &str = "tiff-capture.jsonl";
const CAPTURE_FILE_MODE: u32 = 0o640;
const CAPTURE_DIRECTORY_MODE: u32 = 0o2750;
const IMAGE_TOPICS: &[&str] = &["Image"];
/// Transient TIFFs disappear after quantitation, so a wedged HTTP server must
/// not consume the whole window before the SCPI fallback is tried.
const HTTP_FETCH_TIMEOUT: Duration = Duration::from_secs(30);
/// Bound on concurrently in-flight capture downloads per machine.
const MAX_CONCURRENT_CAPTURES: usize = 4;
/// A subscription that survives at least this long resets reconnect backoff.
const HEALTHY_SESSION: Duration = Duration::from_secs(30);
/// How long shutdown waits for in-flight captures to land their manifests.
pub(crate) const SHUTDOWN_CAPTURE_GRACE: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, PartialEq, Serialize)]
struct ImageMetadata {
    run: String,
    stage: u32,
    cycle: u32,
    step: u32,
    point: u32,
    emission: String,
    excitation: String,
    exposure_ms: f64,
    exposure_index: u32,
    lamp: f64,
}

#[derive(Debug, Clone, PartialEq)]
struct ParsedImageEvent {
    metadata: ImageMetadata,
    instrument_path: String,
    instrument_filename: String,
    experiment_path: String,
    scpi_path: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum DownloadSource {
    Http,
    Scpi,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum CaptureOutcome {
    Captured,
    AlreadyExists,
    InvalidEvent,
    DownloadFailed,
    InvalidTiff,
    WriteFailed,
}

#[derive(Debug, Serialize)]
struct ManifestRecord {
    raw_event: String,
    parsed_metadata: Option<ImageMetadata>,
    received_at: String,
    completed_at: String,
    source_method: Option<DownloadSource>,
    local_path: Option<String>,
    instrument_path: Option<String>,
    byte_count: Option<u64>,
    sha256: Option<String>,
    outcome: CaptureOutcome,
    error: Option<String>,
}

impl ManifestRecord {
    fn new(raw_event: String) -> Self {
        Self {
            raw_event,
            parsed_metadata: None,
            received_at: timestamp_now(),
            completed_at: String::new(),
            source_method: None,
            local_path: None,
            instrument_path: None,
            byte_count: None,
            sha256: None,
            outcome: CaptureOutcome::InvalidEvent,
            error: None,
        }
    }

    fn complete(&mut self, outcome: CaptureOutcome, error: Option<String>) {
        self.completed_at = timestamp_now();
        self.outcome = outcome;
        if error.is_some() {
            self.error = error;
        }
    }
}

fn timestamp_now() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn required_option<'a>(response: &'a OkResponse, name: &str) -> Result<&'a Value> {
    response
        .options
        .get(name)
        .ok_or_else(|| anyhow!("missing -{name} option"))
}

fn required_string(response: &OkResponse, name: &str) -> Result<String> {
    String::try_from(required_option(response, name)?)
        .map_err(|_| anyhow!("-{name} must be a string"))
}

fn required_i64(response: &OkResponse, name: &str) -> Result<i64> {
    i64::try_from(required_option(response, name)?)
        .map_err(|_| anyhow!("-{name} must be an integer"))
}

fn required_positive_u32(response: &OkResponse, name: &str) -> Result<u32> {
    let value = required_i64(response, name)?;
    u32::try_from(value)
        .ok()
        .filter(|value| *value > 0)
        .ok_or_else(|| anyhow!("-{name} must be a positive 32-bit integer"))
}

fn required_nonnegative_number(response: &OkResponse, name: &str) -> Result<f64> {
    let value = f64::try_from(required_option(response, name)?)
        .map_err(|_| anyhow!("-{name} must be numeric"))?;
    if !value.is_finite() || value < 0.0 {
        return Err(anyhow!("-{name} must be finite and nonnegative"));
    }
    Ok(value)
}

fn parse_options(raw: &str) -> Result<OkResponse> {
    let mut input = raw.as_bytes();
    let response = OkResponse::parse(&mut input)
        .map_err(|e| anyhow!("could not parse Image event options: {e}"))?;
    if !input.iter().all(u8::is_ascii_whitespace) {
        return Err(anyhow!(
            "unexpected trailing Image event data: {}",
            String::from_utf8_lossy(input)
        ));
    }
    if !response.args.is_empty() {
        return Err(anyhow!("unexpected positional Image event arguments"));
    }
    Ok(response)
}

fn validate_safe_component(value: &str, label: &str) -> Result<()> {
    // A leading '-' would parse as an option in the EXP:READ? fallback
    // command, so such components are rejected outright.
    if value.is_empty()
        || matches!(value, "." | "..")
        || value.starts_with('-')
        || value.contains(['/', '\\', '\0'])
        || value.chars().any(char::is_control)
    {
        return Err(anyhow!("unsafe {label} path component"));
    }
    Ok(())
}

fn validate_filter(value: &str, prefix: char, label: &str) -> Result<String> {
    let mut chars = value.chars();
    let actual_prefix = chars
        .next()
        .ok_or_else(|| anyhow!("empty -{label} filter"))?;
    let digits = chars.as_str();
    if !actual_prefix.eq_ignore_ascii_case(&prefix)
        || digits.is_empty()
        || !digits.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err(anyhow!(
            "-{label} must have the form {}<number>",
            prefix.to_ascii_lowercase()
        ));
    }
    Ok(format!("{}{}", prefix.to_ascii_lowercase(), digits))
}

fn has_unsafe_path_components(path: &str) -> bool {
    if path.contains(['\\', '\0']) {
        return true;
    }
    let Some(experiment_path) = path.strip_prefix("EXPERIMENTS:") else {
        return true;
    };
    experiment_path
        .split('/')
        .any(|component| component.is_empty() || matches!(component, "." | ".."))
}

fn parse_image_event(raw: &str) -> Result<ParsedImageEvent> {
    let response = parse_options(raw)?;
    let run = required_string(&response, "run")?;
    validate_safe_component(&run, "run")?;

    let stage = required_positive_u32(&response, "stage")?;
    let cycle = required_positive_u32(&response, "cycle")?;
    let step = required_positive_u32(&response, "step")?;
    let point = required_positive_u32(&response, "point")?;
    let emission = validate_filter(&required_string(&response, "emission")?, 'm', "emission")?;
    let excitation = validate_filter(
        &required_string(&response, "excitation")?,
        'x',
        "excitation",
    )?;
    let exposure_ms = required_nonnegative_number(&response, "exposure")?;
    if exposure_ms == 0.0 {
        return Err(anyhow!("-exposure must be greater than zero"));
    }
    let lamp = required_nonnegative_number(&response, "lamp")?;
    let instrument_path = required_string(&response, "filepath")?;

    if has_unsafe_path_components(&instrument_path) {
        return Err(anyhow!("instrument filepath contains unsafe components"));
    }

    let expected_directory = format!("EXPERIMENTS:{run}/{IMAGE_SUBDIRECTORY}/");
    let instrument_filename = instrument_path
        .strip_prefix(&expected_directory)
        .ok_or_else(|| {
            anyhow!("instrument filepath is not the expected image directory for run {run:?}")
        })?
        .to_string();
    validate_safe_component(&instrument_filename, "instrument filename")?;

    let (stem, extension) = instrument_filename
        .rsplit_once('.')
        .ok_or_else(|| anyhow!("instrument filename has no extension"))?;
    if !matches!(extension.to_ascii_lowercase().as_str(), "tif" | "tiff") {
        return Err(anyhow!("instrument filename is not a TIFF"));
    }

    let expected_stem_prefix = format!(
        "S{stage:02}_C{cycle:03}_T{step:02}_P{:04}_{}_{}_E",
        point,
        emission.to_ascii_uppercase(),
        excitation.to_ascii_uppercase(),
    );
    let exposure_index_text = stem.strip_prefix(&expected_stem_prefix).ok_or_else(|| {
        anyhow!("instrument filename does not match the event acquisition metadata")
    })?;
    let exposure_index = exposure_index_text
        .parse::<u32>()
        .ok()
        .filter(|index| *index > 0)
        .ok_or_else(|| anyhow!("instrument filename has an invalid exposure index"))?;

    let experiment_path = format!("{run}/{IMAGE_SUBDIRECTORY}/{instrument_filename}");
    let scpi_path = quote_string_if_needed(&experiment_path);
    Ok(ParsedImageEvent {
        metadata: ImageMetadata {
            run,
            stage,
            cycle,
            step,
            point,
            emission,
            excitation,
            exposure_ms,
            exposure_index,
            lamp,
        },
        instrument_path,
        instrument_filename,
        experiment_path,
        scpi_path,
    })
}

fn safe_manifest_run(raw: &str) -> Option<String> {
    let response = parse_options(raw).ok()?;
    let run = required_string(&response, "run").ok()?;
    validate_safe_component(&run, "run").ok()?;
    Some(run)
}

fn destination_path(capture_root: &Path, event: &ParsedImageEvent) -> PathBuf {
    capture_root
        .join(&event.metadata.run)
        .join(IMAGE_SUBDIRECTORY)
        .join(&event.instrument_filename)
}

fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn has_tiff_signature(bytes: &[u8]) -> bool {
    matches!(
        bytes.get(..4),
        Some(b"II\x2a\x00" | b"MM\x00\x2a" | b"II\x2b\x00" | b"MM\x00\x2b")
    )
}

type FetchFuture<'a> = Pin<Box<dyn Future<Output = Result<Vec<u8>>> + Send + 'a>>;

trait TiffFetcher: Send + Sync {
    fn http_enabled(&self) -> bool;
    fn fetch_http<'a>(&'a self, experiment_path: &'a str) -> FetchFuture<'a>;
    fn fetch_scpi<'a>(&'a self, scpi_path: &'a str) -> FetchFuture<'a>;
}

struct InstrumentTiffFetcher {
    connection: Arc<QSConnection>,
    server: Option<Arc<ServerClient>>,
}

impl TiffFetcher for InstrumentTiffFetcher {
    fn http_enabled(&self) -> bool {
        self.server.is_some()
    }

    fn fetch_http<'a>(&'a self, experiment_path: &'a str) -> FetchFuture<'a> {
        Box::pin(async move {
            self.server
                .as_ref()
                .ok_or_else(|| anyhow!("qslib-server is disabled"))?
                .get_file("experiments", experiment_path, None)
                .await
                .map_err(anyhow::Error::from)
        })
    }

    fn fetch_scpi<'a>(&'a self, scpi_path: &'a str) -> FetchFuture<'a> {
        Box::pin(async move {
            self.connection
                .get_exp_file(scpi_path)
                .await
                .map_err(anyhow::Error::from)
        })
    }
}

async fn download_tiff(
    fetcher: &dyn TiffFetcher,
    event: &ParsedImageEvent,
) -> Result<(Vec<u8>, DownloadSource)> {
    let mut http_error = None;
    if fetcher.http_enabled() {
        let attempt = tokio::time::timeout(
            HTTP_FETCH_TIMEOUT,
            fetcher.fetch_http(&event.experiment_path),
        )
        .await
        .unwrap_or_else(|_| {
            Err(anyhow!(
                "HTTP fetch timed out after {}s",
                HTTP_FETCH_TIMEOUT.as_secs()
            ))
        });
        match attempt {
            Ok(bytes) => return Ok((bytes, DownloadSource::Http)),
            Err(err) => {
                debug!(
                    "HTTP TIFF fetch of {} failed ({}); falling back to Observer EXP:READ?",
                    event.experiment_path, err
                );
                http_error = Some(err);
            }
        }
    }

    match fetcher.fetch_scpi(&event.scpi_path).await {
        Ok(bytes) => Ok((bytes, DownloadSource::Scpi)),
        Err(scpi_error) => match http_error {
            Some(http_error) => Err(anyhow!(
                "HTTP fetch failed ({http_error}); Observer EXP:READ? failed ({scpi_error})"
            )),
            None => Err(anyhow!("Observer EXP:READ? failed ({scpi_error})")),
        },
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PublishResult {
    Published,
    AlreadyExists,
}

#[cfg(unix)]
fn set_capture_permissions(path: &Path, mode: u32) -> io::Result<()> {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode))
}

#[cfg(not(unix))]
fn set_capture_permissions(_path: &Path, _mode: u32) -> io::Result<()> {
    Ok(())
}

fn ensure_capture_tree(capture_root: &Path, directory: &Path) -> io::Result<()> {
    let relative = directory.strip_prefix(capture_root).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "capture directory is outside the configured root",
        )
    })?;
    // Only directories this call creates are chmodded: chmod(2) follows
    // symlinks, and a pre-existing (administrator-provisioned) directory's
    // mode is that administrator's decision.
    if !capture_root.exists() {
        std::fs::create_dir_all(capture_root)?;
        set_capture_permissions(capture_root, CAPTURE_DIRECTORY_MODE)?;
    }
    let mut current = capture_root.to_path_buf();
    for component in relative.components() {
        current.push(component);
        match std::fs::create_dir(&current) {
            Ok(()) => set_capture_permissions(&current, CAPTURE_DIRECTORY_MODE)?,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn rename_noreplace(source: &Path, destination: &Path) -> io::Result<()> {
    match rustix::fs::renameat_with(
        rustix::fs::CWD,
        source,
        rustix::fs::CWD,
        destination,
        rustix::fs::RenameFlags::NOREPLACE,
    ) {
        Ok(()) => Ok(()),
        // Filesystems without RENAME_NOREPLACE support (NFS, FUSE, older
        // kernels) report EINVAL or ENOSYS; use the portable fallback there
        // rather than failing every capture.
        Err(rustix::io::Errno::INVAL | rustix::io::Errno::NOSYS) => {
            link_noreplace(source, destination)
        }
        Err(err) => Err(io::Error::from_raw_os_error(err.raw_os_error())),
    }
}

#[cfg(not(target_os = "linux"))]
fn rename_noreplace(source: &Path, destination: &Path) -> io::Result<()> {
    link_noreplace(source, destination)
}

// Creating the destination hard link publishes the complete file in one
// operation and fails if the name already exists. This is the portable
// no-clobber fallback where renameat2(RENAME_NOREPLACE) is unavailable.
fn link_noreplace(source: &Path, destination: &Path) -> io::Result<()> {
    std::fs::hard_link(source, destination)?;
    std::fs::remove_file(source)
}

fn publish_atomic(
    capture_root: &Path,
    destination: &Path,
    bytes: &[u8],
) -> io::Result<PublishResult> {
    let parent = destination
        .parent()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "destination has no parent"))?;
    ensure_capture_tree(capture_root, parent)?;

    let mut temporary = tempfile::Builder::new()
        .prefix(".tiff-capture-")
        .tempfile_in(parent)?;
    temporary.write_all(bytes)?;
    temporary.flush()?;
    set_capture_permissions(temporary.path(), CAPTURE_FILE_MODE)?;
    temporary.as_file().sync_all()?;

    match rename_noreplace(temporary.path(), destination) {
        Ok(()) => Ok(PublishResult::Published),
        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => Ok(PublishResult::AlreadyExists),
        Err(err) => Err(err),
    }
}

async fn append_manifest(
    capture_root: &Path,
    run: &str,
    manifest_lock: &Mutex<()>,
    record: &ManifestRecord,
) -> Result<()> {
    let _guard = manifest_lock.lock().await;
    let run_directory = capture_root.join(run);
    let provision_root = capture_root.to_path_buf();
    let provision_directory = run_directory.clone();
    tokio::task::spawn_blocking(move || ensure_capture_tree(&provision_root, &provision_directory))
        .await
        .context("capture directory provisioning task failed")?
        .with_context(|| format!("creating {}", run_directory.display()))?;
    let manifest_path = run_directory.join(MANIFEST_FILENAME);
    let mut line = serde_json::to_vec(record).context("serializing TIFF capture manifest entry")?;
    line.push(b'\n');
    let mut manifest = tokio::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&manifest_path)
        .await
        .with_context(|| format!("opening {}", manifest_path.display()))?;
    #[cfg(unix)]
    tokio::fs::set_permissions(
        &manifest_path,
        std::fs::Permissions::from_mode(CAPTURE_FILE_MODE),
    )
    .await
    .with_context(|| format!("setting permissions on {}", manifest_path.display()))?;
    manifest
        .write_all(&line)
        .await
        .with_context(|| format!("appending {}", manifest_path.display()))?;
    manifest
        .flush()
        .await
        .with_context(|| format!("flushing {}", manifest_path.display()))?;
    // The manifest is the durable record of transient files; a crash must not
    // lose entries that were already reported as written.
    manifest
        .sync_data()
        .await
        .with_context(|| format!("syncing {}", manifest_path.display()))?;
    Ok(())
}

async fn finish_manifest(
    capture_root: &Path,
    run: &str,
    manifest_lock: &Mutex<()>,
    mut record: ManifestRecord,
    outcome: CaptureOutcome,
    record_error: Option<String>,
    machine_name: &str,
) {
    record.complete(outcome, record_error);
    if let Err(err) = append_manifest(capture_root, run, manifest_lock, &record).await {
        error!(
            "Could not append TIFF capture manifest for machine {} run {:?}: {}",
            machine_name, run, err
        );
    }
}

async fn handle_image_event(
    raw_event: String,
    capture_root: PathBuf,
    machine_name: String,
    fetcher: Arc<dyn TiffFetcher>,
    manifest_lock: Arc<Mutex<()>>,
) {
    let mut record = ManifestRecord::new(raw_event.clone());
    let event = match parse_image_event(&raw_event) {
        Ok(event) => event,
        Err(err) => {
            warn!(
                "Ignoring malformed Image event from machine {}: {}; raw event: {}",
                machine_name, err, raw_event
            );
            if let Some(run) = safe_manifest_run(&raw_event) {
                finish_manifest(
                    &capture_root,
                    &run,
                    &manifest_lock,
                    record,
                    CaptureOutcome::InvalidEvent,
                    Some(err.to_string()),
                    &machine_name,
                )
                .await;
            }
            return;
        }
    };

    let (outcome, record_error) = capture_image(
        &event,
        &capture_root,
        &machine_name,
        fetcher.as_ref(),
        &mut record,
    )
    .await;
    finish_manifest(
        &capture_root,
        &event.metadata.run,
        &manifest_lock,
        record,
        outcome,
        record_error,
        &machine_name,
    )
    .await;
}

/// Capture one parsed image event, filling in `record` as far as the capture
/// gets, and return the outcome and error to complete the manifest record with.
async fn capture_image(
    event: &ParsedImageEvent,
    capture_root: &Path,
    machine_name: &str,
    fetcher: &dyn TiffFetcher,
    record: &mut ManifestRecord,
) -> (CaptureOutcome, Option<String>) {
    let destination = destination_path(capture_root, event);
    record.parsed_metadata = Some(event.metadata.clone());
    record.local_path = Some(destination.to_string_lossy().into_owned());
    record.instrument_path = Some(event.instrument_path.clone());

    match tokio::fs::metadata(&destination).await {
        Ok(metadata) => {
            record.byte_count = Some(metadata.len());
            match tokio::fs::read(&destination).await {
                Ok(existing) => record.sha256 = Some(sha256_hex(&existing)),
                Err(err) => {
                    warn!(
                        "Could not hash existing TIFF {} for machine {}: {}",
                        destination.display(),
                        machine_name,
                        err
                    );
                    record.error = Some(format!("could not hash existing file: {err}"));
                }
            }
            info!(
                "Preserved existing TIFF {} for machine {}",
                destination.display(),
                machine_name
            );
            return (CaptureOutcome::AlreadyExists, None);
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => {
            error!(
                "Could not inspect TIFF destination {} for machine {}: {}",
                destination.display(),
                machine_name,
                err
            );
            return (CaptureOutcome::WriteFailed, Some(err.to_string()));
        }
    }

    let (bytes, source) = match download_tiff(fetcher, event).await {
        Ok(download) => download,
        Err(err) => {
            warn!(
                "Missed transient TIFF {} from machine {}: {}",
                event.instrument_path, machine_name, err
            );
            return (CaptureOutcome::DownloadFailed, Some(err.to_string()));
        }
    };

    record.source_method = Some(source);
    record.byte_count = Some(bytes.len() as u64);
    record.sha256 = Some(sha256_hex(&bytes));

    if !has_tiff_signature(&bytes) {
        warn!(
            "Downloaded file {} from machine {} does not have a TIFF signature",
            event.instrument_path, machine_name
        );
        return (
            CaptureOutcome::InvalidTiff,
            Some("downloaded bytes do not have a TIFF signature".to_string()),
        );
    }

    let publish_destination = destination.clone();
    let publish_root = capture_root.to_path_buf();
    let publish_result = tokio::task::spawn_blocking(move || {
        publish_atomic(&publish_root, &publish_destination, &bytes)
    })
    .await;
    match publish_result {
        Ok(Ok(PublishResult::Published)) => {
            info!(
                "Captured TIFF from machine {} via {:?}: {}",
                machine_name,
                source,
                destination.display()
            );
            (CaptureOutcome::Captured, None)
        }
        Ok(Ok(PublishResult::AlreadyExists)) => {
            info!(
                "Preserved TIFF {} for machine {} because it was published concurrently",
                destination.display(),
                machine_name
            );
            (CaptureOutcome::AlreadyExists, None)
        }
        Ok(Err(err)) => {
            error!(
                "Could not publish TIFF {} for machine {}: {}",
                destination.display(),
                machine_name,
                err
            );
            (CaptureOutcome::WriteFailed, Some(err.to_string()))
        }
        Err(err) => {
            error!(
                "TIFF publication task failed for machine {}: {}",
                machine_name, err
            );
            (CaptureOutcome::WriteFailed, Some(err.to_string()))
        }
    }
}

async fn run_tiff_capture(
    mut image_sub: StreamMap<String, BroadcastStream<LogMessage>>,
    capture_root: PathBuf,
    machine_name: String,
    connection: Arc<QSConnection>,
    server: Option<Arc<ServerClient>>,
    manifest_lock: Arc<Mutex<()>>,
    cancellation: CancellationToken,
) {
    info!(
        "Observer Image subscription active for {} with TIFF capture at {}",
        machine_name,
        capture_root.display()
    );
    let fetcher: Arc<dyn TiffFetcher> = Arc::new(InstrumentTiffFetcher { connection, server });
    // Bound in-flight downloads; queued events wait on a permit inside their
    // task, so a burst cannot buffer an unbounded number of TIFFs in memory.
    let download_permits = Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_CAPTURES));
    let mut captures = JoinSet::new();

    loop {
        tokio::select! {
            _ = cancellation.cancelled() => {
                // Give in-flight captures a moment to land their manifest
                // records; stragglers are aborted when the set drops.
                let drain = async {
                    while captures.join_next().await.is_some() {}
                };
                let _ = tokio::time::timeout(SHUTDOWN_CAPTURE_GRACE, drain).await;
                info!("TIFF capture task stopping for {}", machine_name);
                return;
            }
            message = image_sub.next() => {
                let Some((_, message)) = message else {
                    // In-flight captures continue across the reconnect; the
                    // manifest lock is shared with the supervisor, so their
                    // appends stay serialized with the next session's.
                    captures.detach_all();
                    info!("TIFF capture subscription ended for {}", machine_name);
                    return;
                };
                let message = match message {
                    Ok(message) => message,
                    Err(BroadcastStreamRecvError::Lagged(count)) => {
                        warn!(
                            "Machine {} TIFF capture subscription lagged by {} Image events",
                            machine_name, count
                        );
                        continue;
                    }
                };
                if message.topic != "Image" {
                    continue;
                }

                let permits = download_permits.clone();
                let raw_event = message.message;
                let event_root = capture_root.clone();
                let event_machine = machine_name.clone();
                let event_fetcher = fetcher.clone();
                let event_lock = manifest_lock.clone();
                captures.spawn(async move {
                    let _permit = permits
                        .acquire_owned()
                        .await
                        .expect("capture semaphore is never closed");
                    handle_image_event(
                        raw_event,
                        event_root,
                        event_machine,
                        event_fetcher,
                        event_lock,
                    )
                    .await;
                });
            }
            completed = captures.join_next(), if !captures.is_empty() => {
                if let Some(Err(err)) = completed {
                    error!("TIFF capture worker for machine {} failed: {}", machine_name, err);
                }
            }
        }
    }
}

pub(crate) async fn supervise_tiff_capture(
    host: String,
    capture_root: PathBuf,
    machine_name: String,
    capture_group: Option<String>,
    server: Option<Arc<ServerClient>>,
    cancellation: CancellationToken,
) -> Result<()> {
    if let Some(group) = capture_group.as_deref() {
        verify_capture_group(&capture_root, group, &machine_name);
    }
    // One lock for the machine's lifetime, so captures that outlive a
    // reconnect still serialize their manifest appends with the next session.
    let manifest_lock = Arc::new(Mutex::new(()));
    let mut backoff_secs = 1_u64;
    loop {
        let connection = tokio::select! {
            _ = cancellation.cancelled() => return Ok(()),
            result = connect_direct(&host) => result,
        };

        match connection {
            Ok(connection) => {
                let connection = Arc::new(connection);
                let subscription = async {
                    AccessLevelSet::new(AccessLevel::Observer)
                        .send(&connection)
                        .await?
                        .receive_response()
                        .await??;
                    connection
                        .subscribe_log_with_options(IMAGE_TOPICS, true)
                        .await
                        .map_err(anyhow::Error::from)
                }
                .await;

                match subscription {
                    Ok(image_sub) => {
                        let session_started = tokio::time::Instant::now();
                        run_tiff_capture(
                            image_sub,
                            capture_root.clone(),
                            machine_name.clone(),
                            connection,
                            server.clone(),
                            manifest_lock.clone(),
                            cancellation.clone(),
                        )
                        .await;
                        if cancellation.is_cancelled() {
                            return Ok(());
                        }
                        // Only a session that actually held reset the backoff;
                        // a subscription that dies immediately must not turn
                        // reconnection into a one-second tight loop.
                        if session_started.elapsed() >= HEALTHY_SESSION {
                            backoff_secs = 1;
                        }
                        warn!(
                            "TIFF capture subscription for {} ended; reconnecting",
                            machine_name
                        );
                    }
                    Err(error) => warn!(
                        "Could not establish Observer Image subscription for {}: {error:#}",
                        machine_name
                    ),
                }
            }
            Err(error) => warn!(
                "TIFF capture connection to {} failed: {}; retrying in {} seconds",
                machine_name, error, backoff_secs
            ),
        }

        tokio::select! {
            _ = cancellation.cancelled() => return Ok(()),
            _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
        }
        backoff_secs = (backoff_secs * 2).min(300);
    }
}

/// Warn (without failing) when the administrator-provisioned capture root does
/// not match the configured group or is missing its setgid bit; the
/// configuration otherwise only documents intent and a mismatch would surface
/// as silently wrong ownership on captured files.
#[cfg(unix)]
fn verify_capture_group(capture_root: &Path, group: &str, machine_name: &str) {
    use std::os::unix::fs::MetadataExt;

    let metadata = match std::fs::metadata(capture_root) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            info!(
                "TIFF capture root {} for {} does not exist yet; it will be created with group {} expected",
                capture_root.display(),
                machine_name,
                group
            );
            return;
        }
        Err(error) => {
            warn!(
                "Could not inspect TIFF capture root {} for {}: {}",
                capture_root.display(),
                machine_name,
                error
            );
            return;
        }
    };
    match resolve_group_id(group) {
        Some(gid) if gid == metadata.gid() => {}
        Some(gid) => warn!(
            "TIFF capture root {} for {} has gid {} but tiff_capture_group {:?} is gid {}; captured files will not get the intended group",
            capture_root.display(),
            machine_name,
            metadata.gid(),
            group,
            gid
        ),
        None => warn!(
            "tiff_capture_group {:?} for {} is not a known group on this host",
            group, machine_name
        ),
    }
    if metadata.mode() & 0o2000 == 0 {
        warn!(
            "TIFF capture root {} for {} is missing the setgid bit; run directories will not inherit the intended group",
            capture_root.display(),
            machine_name
        );
    }
}

#[cfg(not(unix))]
fn verify_capture_group(_capture_root: &Path, _group: &str, _machine_name: &str) {}

#[cfg(unix)]
fn resolve_group_id(group: &str) -> Option<u32> {
    let name = std::ffi::CString::new(group).ok()?;
    let mut grp: libc::group = unsafe { std::mem::zeroed() };
    let mut buffer = vec![0_u8; 4096];
    let mut result: *mut libc::group = std::ptr::null_mut();
    let status = unsafe {
        libc::getgrnam_r(
            name.as_ptr(),
            &mut grp,
            buffer.as_mut_ptr().cast(),
            buffer.len(),
            &mut result,
        )
    };
    if status == 0 && !result.is_null() {
        Some(grp.gr_gid)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex as StdMutex;

    use serde_json::Value as JsonValue;

    use super::*;

    const RUN: &str = "tifftest-2d72d585";
    const TRIAL_IMAGE_E1: &str = "-run='tifftest-2d72d585' -stage=1 -cycle=1 -step=1 -point=1  -emission=m4 -excitation=x1  -exposure=40 -lamp=90 -filepath='EXPERIMENTS:tifftest-2d72d585/apldbio/sds/images/S01_C001_T01_P0001_M4_X1_E1.tiff'";
    const TRIAL_IMAGE_E2: &str = "-run='tifftest-2d72d585' -stage=1 -cycle=1 -step=1 -point=1  -emission=m4 -excitation=x1  -exposure=550 -lamp=90 -filepath='EXPERIMENTS:tifftest-2d72d585/apldbio/sds/images/S01_C001_T01_P0001_M4_X1_E2.tiff'";

    fn image_event(exposure: u32, exposure_index: u32) -> String {
        format!(
            "-run='{RUN}' -stage=1 -cycle=1 -step=1 -point=1  \
             -emission=m4 -excitation=x1  -exposure={exposure} -lamp=90 \
             -filepath='EXPERIMENTS:{RUN}/{IMAGE_SUBDIRECTORY}/\
             S01_C001_T01_P0001_M4_X1_E{exposure_index}.tiff'"
        )
    }

    fn tiff_bytes() -> Vec<u8> {
        b"II\x2a\x00test-tiff".to_vec()
    }

    struct MockFetcher {
        http_enabled: bool,
        http_results: StdMutex<VecDeque<std::result::Result<Vec<u8>, String>>>,
        scpi_results: StdMutex<VecDeque<std::result::Result<Vec<u8>, String>>>,
        http_paths: StdMutex<Vec<String>>,
        scpi_paths: StdMutex<Vec<String>>,
    }

    impl MockFetcher {
        fn new(
            http_enabled: bool,
            http: impl IntoIterator<Item = std::result::Result<Vec<u8>, String>>,
            scpi: impl IntoIterator<Item = std::result::Result<Vec<u8>, String>>,
        ) -> Self {
            Self {
                http_enabled,
                http_results: StdMutex::new(http.into_iter().collect()),
                scpi_results: StdMutex::new(scpi.into_iter().collect()),
                http_paths: StdMutex::new(Vec::new()),
                scpi_paths: StdMutex::new(Vec::new()),
            }
        }
    }

    impl TiffFetcher for MockFetcher {
        fn http_enabled(&self) -> bool {
            self.http_enabled
        }

        fn fetch_http<'a>(&'a self, path: &'a str) -> FetchFuture<'a> {
            self.http_paths.lock().unwrap().push(path.to_string());
            let result = self
                .http_results
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected HTTP fetch");
            Box::pin(async move { result.map_err(anyhow::Error::msg) })
        }

        fn fetch_scpi<'a>(&'a self, path: &'a str) -> FetchFuture<'a> {
            self.scpi_paths.lock().unwrap().push(path.to_string());
            let result = self
                .scpi_results
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected SCPI fetch");
            Box::pin(async move { result.map_err(anyhow::Error::msg) })
        }
    }

    #[test]
    fn parses_quoted_trial_events_and_both_exposures() {
        assert_eq!(image_event(40, 1), TRIAL_IMAGE_E1);
        assert_eq!(image_event(550, 2), TRIAL_IMAGE_E2);

        let first = parse_image_event(TRIAL_IMAGE_E1).unwrap();
        assert_eq!(first.metadata.run, RUN);
        assert_eq!(first.metadata.stage, 1);
        assert_eq!(first.metadata.cycle, 1);
        assert_eq!(first.metadata.step, 1);
        assert_eq!(first.metadata.point, 1);
        assert_eq!(first.metadata.emission, "m4");
        assert_eq!(first.metadata.excitation, "x1");
        assert_eq!(first.metadata.exposure_ms, 40.0);
        assert_eq!(first.metadata.exposure_index, 1);
        assert_eq!(first.metadata.lamp, 90.0);
        assert_eq!(
            first.experiment_path,
            format!("{RUN}/{IMAGE_SUBDIRECTORY}/S01_C001_T01_P0001_M4_X1_E1.tiff")
        );

        let second = parse_image_event(TRIAL_IMAGE_E2).unwrap();
        assert_eq!(second.metadata.exposure_ms, 550.0);
        assert_eq!(second.metadata.exposure_index, 2);
    }

    #[test]
    fn quotes_spaced_run_name_for_scpi_fallback() {
        let event = TRIAL_IMAGE_E1.replace(RUN, "TIFF trial with spaces");
        let parsed = parse_image_event(&event).unwrap();
        assert_eq!(parsed.metadata.run, "TIFF trial with spaces");
        assert_eq!(
            parsed.scpi_path,
            "\"TIFF trial with spaces/apldbio/sds/images/S01_C001_T01_P0001_M4_X1_E1.tiff\""
        );
    }

    #[test]
    fn rejects_non_tiff_run_mismatch_wrong_directory_and_traversal() {
        let non_tiff = image_event(40, 1).replace(".tiff'", ".quant'");
        assert!(parse_image_event(&non_tiff).is_err());

        let wrong_run =
            image_event(40, 1).replace(&format!("EXPERIMENTS:{RUN}/"), "EXPERIMENTS:another-run/");
        assert!(parse_image_event(&wrong_run).is_err());

        let wrong_directory =
            image_event(40, 1).replace("/apldbio/sds/images/", "/apldbio/sds/filter/");
        assert!(parse_image_event(&wrong_directory).is_err());

        let traversal = image_event(40, 1).replace(&format!("-run='{RUN}'"), "-run='../escaped'");
        assert!(parse_image_event(&traversal).is_err());

        let path_traversal =
            image_event(40, 1).replace("/apldbio/sds/images/", "/apldbio/sds/images/../");
        assert!(parse_image_event(&path_traversal).is_err());

        let negative_point = image_event(40, 1).replace("-point=1", "-point=-1");
        assert!(parse_image_event(&negative_point).is_err());

        // A leading '-' run would parse as an option in the EXP:READ? fallback.
        let dash_run = image_event(40, 1).replace(RUN, "-dashed-run");
        assert!(parse_image_event(&dash_run).is_err());
    }

    #[test]
    fn rejects_filename_metadata_mismatch() {
        let wrong_cycle = image_event(40, 1).replace("C001", "C003");
        assert!(parse_image_event(&wrong_cycle).is_err());
        let wrong_filter = image_event(40, 1).replace("_M4_X1_", "_M5_X1_");
        assert!(parse_image_event(&wrong_filter).is_err());
    }

    #[test]
    fn destination_preserves_eds_layout() {
        let event = parse_image_event(&image_event(40, 1)).unwrap();
        assert_eq!(
            destination_path(Path::new("/captures"), &event),
            PathBuf::from(format!(
                "/captures/{RUN}/apldbio/sds/images/S01_C001_T01_P0001_M4_X1_E1.tiff"
            ))
        );
    }

    #[test]
    fn validates_classic_and_bigtiff_signatures() {
        assert!(has_tiff_signature(b"II\x2a\x00more"));
        assert!(has_tiff_signature(b"MM\x00\x2amore"));
        assert!(has_tiff_signature(b"II\x2b\x00more"));
        assert!(has_tiff_signature(b"MM\x00\x2bmore"));
        assert!(!has_tiff_signature(b"not a tiff"));
        assert!(!has_tiff_signature(b"II\x2a"));
    }

    #[test]
    fn calculates_sha256() {
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn manifest_serializes_all_capture_fields() {
        let event = parse_image_event(&image_event(40, 1)).unwrap();
        let mut record = ManifestRecord::new(image_event(40, 1));
        record.parsed_metadata = Some(event.metadata);
        record.source_method = Some(DownloadSource::Http);
        record.local_path = Some("/captures/run/image.tiff".to_string());
        record.instrument_path = Some(event.instrument_path);
        record.byte_count = Some(42);
        record.sha256 = Some("abcd".to_string());
        record.complete(CaptureOutcome::Captured, None);

        let value = serde_json::to_value(record).unwrap();
        assert!(value["raw_event"].is_string());
        assert_eq!(value["parsed_metadata"]["exposure_ms"], 40.0);
        assert!(value["received_at"].is_string());
        assert!(value["completed_at"].is_string());
        assert_eq!(value["source_method"], "http");
        assert_eq!(value["local_path"], "/captures/run/image.tiff");
        assert!(value["instrument_path"].is_string());
        assert_eq!(value["byte_count"], 42);
        assert_eq!(value["sha256"], "abcd");
        assert_eq!(value["outcome"], "captured");
    }

    #[cfg(unix)]
    #[test]
    fn provisioning_leaves_preexisting_directory_modes_alone() {
        use std::os::unix::fs::PermissionsExt;

        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("captures");
        std::fs::create_dir(&root).unwrap();
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o750)).unwrap();
        let run_dir = root.join("run/apldbio");
        std::fs::create_dir_all(root.join("run")).unwrap();
        std::fs::set_permissions(root.join("run"), std::fs::Permissions::from_mode(0o700)).unwrap();

        ensure_capture_tree(&root, &run_dir).unwrap();

        // Administrator-provisioned directories keep their modes; only newly
        // created ones get the capture mode.
        assert_eq!(
            std::fs::metadata(&root).unwrap().permissions().mode() & 0o7777,
            0o750
        );
        assert_eq!(
            std::fs::metadata(root.join("run"))
                .unwrap()
                .permissions()
                .mode()
                & 0o7777,
            0o700
        );
        assert_eq!(
            std::fs::metadata(&run_dir).unwrap().permissions().mode() & 0o7777,
            CAPTURE_DIRECTORY_MODE
        );
    }

    #[test]
    fn publishes_atomically_without_overwrite() {
        let temporary = tempfile::tempdir().unwrap();
        let destination = temporary.path().join("nested/image.tiff");
        assert_eq!(
            publish_atomic(temporary.path(), &destination, b"first").unwrap(),
            PublishResult::Published
        );
        assert_eq!(std::fs::read(&destination).unwrap(), b"first");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            assert_eq!(
                std::fs::metadata(&destination)
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o7777,
                CAPTURE_FILE_MODE
            );
            assert_eq!(
                std::fs::metadata(destination.parent().unwrap())
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o7777,
                CAPTURE_DIRECTORY_MODE
            );
        }

        assert_eq!(
            publish_atomic(temporary.path(), &destination, b"second").unwrap(),
            PublishResult::AlreadyExists
        );
        assert_eq!(std::fs::read(&destination).unwrap(), b"first");
        let names: Vec<_> = std::fs::read_dir(destination.parent().unwrap())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(names, ["image.tiff"]);
    }

    #[tokio::test]
    async fn http_success_does_not_use_scpi() {
        let event = parse_image_event(&image_event(40, 1)).unwrap();
        let fetcher = MockFetcher::new(true, [Ok(tiff_bytes())], []);
        let (bytes, source) = download_tiff(&fetcher, &event).await.unwrap();
        assert_eq!(bytes, tiff_bytes());
        assert_eq!(source, DownloadSource::Http);
        assert_eq!(
            fetcher.http_paths.lock().unwrap().as_slice(),
            [format!(
                "{RUN}/{IMAGE_SUBDIRECTORY}/S01_C001_T01_P0001_M4_X1_E1.tiff"
            )]
        );
        assert!(fetcher.scpi_paths.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn falls_back_immediately_from_http_to_scpi() {
        let event = parse_image_event(&image_event(40, 1)).unwrap();
        let fetcher = MockFetcher::new(
            true,
            [Err("HTTP unavailable".to_string())],
            [Ok(tiff_bytes())],
        );
        let (_, source) = download_tiff(&fetcher, &event).await.unwrap();
        assert_eq!(source, DownloadSource::Scpi);
        assert_eq!(
            fetcher.scpi_paths.lock().unwrap().as_slice(),
            [format!(
                "{RUN}/{IMAGE_SUBDIRECTORY}/S01_C001_T01_P0001_M4_X1_E1.tiff"
            )]
        );
    }

    #[tokio::test]
    async fn download_failure_is_nonfatal_and_manifested() {
        let temporary = tempfile::tempdir().unwrap();
        let fetcher: Arc<dyn TiffFetcher> = Arc::new(MockFetcher::new(
            true,
            [Err("HTTP missed file".to_string())],
            [Err("SCPI missed file".to_string())],
        ));
        handle_image_event(
            image_event(40, 1),
            temporary.path().to_path_buf(),
            "test-machine".to_string(),
            fetcher,
            Arc::new(Mutex::new(())),
        )
        .await;

        let manifest =
            std::fs::read_to_string(temporary.path().join(RUN).join(MANIFEST_FILENAME)).unwrap();
        let entry: JsonValue = serde_json::from_str(manifest.trim()).unwrap();
        assert_eq!(entry["outcome"], "download_failed");
        assert!(entry["error"].as_str().unwrap().contains("HTTP"));
        assert!(entry["error"].as_str().unwrap().contains("SCPI"));
    }

    #[tokio::test]
    async fn malformed_event_with_safe_run_is_nonfatal_and_manifested() {
        let temporary = tempfile::tempdir().unwrap();
        let raw_event = image_event(40, 1).replace(".tiff'", ".quant'");
        let no_fetch: Arc<dyn TiffFetcher> = Arc::new(MockFetcher::new(true, [], []));
        handle_image_event(
            raw_event.clone(),
            temporary.path().to_path_buf(),
            "test-machine".to_string(),
            no_fetch,
            Arc::new(Mutex::new(())),
        )
        .await;

        let manifest =
            std::fs::read_to_string(temporary.path().join(RUN).join(MANIFEST_FILENAME)).unwrap();
        let entry: JsonValue = serde_json::from_str(manifest.trim()).unwrap();
        assert_eq!(entry["raw_event"], raw_event);
        assert!(entry["parsed_metadata"].is_null());
        assert_eq!(entry["outcome"], "invalid_event");
    }

    #[tokio::test]
    async fn successful_capture_and_duplicate_are_manifested() {
        let temporary = tempfile::tempdir().unwrap();
        let fetcher: Arc<dyn TiffFetcher> =
            Arc::new(MockFetcher::new(true, [Ok(tiff_bytes())], []));
        let lock = Arc::new(Mutex::new(()));
        handle_image_event(
            image_event(40, 1),
            temporary.path().to_path_buf(),
            "test-machine".to_string(),
            fetcher,
            lock.clone(),
        )
        .await;

        let no_fetch: Arc<dyn TiffFetcher> = Arc::new(MockFetcher::new(true, [], []));
        handle_image_event(
            image_event(40, 1),
            temporary.path().to_path_buf(),
            "test-machine".to_string(),
            no_fetch,
            lock,
        )
        .await;

        let destination = temporary
            .path()
            .join(RUN)
            .join(IMAGE_SUBDIRECTORY)
            .join("S01_C001_T01_P0001_M4_X1_E1.tiff");
        assert_eq!(std::fs::read(destination).unwrap(), tiff_bytes());
        let manifest_path = temporary.path().join(RUN).join(MANIFEST_FILENAME);
        #[cfg(unix)]
        assert_eq!(
            std::fs::metadata(&manifest_path)
                .unwrap()
                .permissions()
                .mode()
                & 0o7777,
            CAPTURE_FILE_MODE
        );
        let manifest = std::fs::read_to_string(manifest_path).unwrap();
        let outcomes: Vec<_> = manifest
            .lines()
            .map(|line| {
                serde_json::from_str::<JsonValue>(line).unwrap()["outcome"]
                    .as_str()
                    .unwrap()
                    .to_string()
            })
            .collect();
        assert_eq!(outcomes, ["captured", "already_exists"]);
    }

    #[tokio::test]
    async fn invalid_tiff_and_local_write_failure_are_nonfatal() {
        let temporary = tempfile::tempdir().unwrap();
        let invalid_fetcher: Arc<dyn TiffFetcher> =
            Arc::new(MockFetcher::new(true, [Ok(b"not-tiff".to_vec())], []));
        handle_image_event(
            image_event(40, 1),
            temporary.path().to_path_buf(),
            "test-machine".to_string(),
            invalid_fetcher,
            Arc::new(Mutex::new(())),
        )
        .await;
        let manifest =
            std::fs::read_to_string(temporary.path().join(RUN).join(MANIFEST_FILENAME)).unwrap();
        let entry: JsonValue = serde_json::from_str(manifest.trim()).unwrap();
        assert_eq!(entry["outcome"], "invalid_tiff");

        let write_failure_root = temporary.path().join("write-failure");
        let write_failure_run = write_failure_root.join(RUN);
        std::fs::create_dir_all(&write_failure_run).unwrap();
        std::fs::write(write_failure_run.join("apldbio"), b"occupied").unwrap();
        let valid_fetcher: Arc<dyn TiffFetcher> =
            Arc::new(MockFetcher::new(true, [Ok(tiff_bytes())], []));
        handle_image_event(
            image_event(550, 2),
            write_failure_root,
            "test-machine".to_string(),
            valid_fetcher,
            Arc::new(Mutex::new(())),
        )
        .await;
        let manifest = std::fs::read_to_string(write_failure_run.join(MANIFEST_FILENAME)).unwrap();
        let entry: JsonValue = serde_json::from_str(manifest.trim()).unwrap();
        assert_eq!(entry["outcome"], "write_failed");
        assert_eq!(
            std::fs::read(write_failure_run.join("apldbio")).unwrap(),
            b"occupied"
        );
    }
}
