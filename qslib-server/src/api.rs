//! `/api/v1` HTTP resource handlers.

use std::collections::VecDeque;
use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::{Extension, Path as AxumPath, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::Json;
use futures::Stream;
use qslib_core::commands::{StatusLedColor, StatusLedMode, SystemLog};
use qslib_core::protocol_validation::{scpi_from_qsl_xml, ProtocolDefinition};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::{broadcast, Semaphore};
use uuid::Uuid;

use crate::auth::{require_role, Principal, Role};
use crate::error::ServerError;
use crate::events::{EventEnvelope, Replay};
use crate::file::{listing_permit, ListBudget, ListLimits};
use crate::links::{encode_segment, Affordances, Hal};
use crate::operation::CreateOperation;
use crate::package;
use crate::service::{
    AcceptedPackageSnapshot, InstrumentOperation, InstrumentResult, OverwriteMode,
    PreflightRunInput, StartRunInput,
};
use crate::state::{sha256_hex, AppState};
use qslib_core::server_api::{CapabilitiesDto, FileContextRoot, StartRunRequest};

const MAX_RESOURCE_LIST_ENTRIES: usize = 20_000;
const MAX_RESOURCE_LIST_BYTES: usize = 4 * 1024 * 1024;
const MAX_RESOURCE_LIST_JOBS: usize = 4;
const MAX_EDS_BYTES: u64 = 2 * 1024 * 1024 * 1024;
static RESOURCE_LIST_JOBS: Semaphore = Semaphore::const_new(MAX_RESOURCE_LIST_JOBS);
const RESOURCE_LIST: ListLimits = ListLimits {
    max_entries: MAX_RESOURCE_LIST_ENTRIES,
    max_bytes: MAX_RESOURCE_LIST_BYTES,
    entries_label: "resource listing",
    bytes_label: "resource listing",
};

fn operation_url(id: Uuid) -> String {
    format!("/api/v1/operations/{id}")
}

fn experiment_url(name: &str) -> String {
    format!("/api/v1/experiments/{}", encode_segment(name))
}

fn package_url(name: &str) -> String {
    format!("{}/package", experiment_url(name))
}

fn run_url(name: &str) -> String {
    format!("/api/v1/runs/{}", encode_segment(name))
}

fn run_protocol_url(name: &str) -> String {
    format!("{}/protocol", run_url(name))
}

fn experiment_directory_url(name: &str) -> String {
    format!("/api/v1/directories/experiments/{}", encode_segment(name))
}

fn run_is_active(name: &str, state: &str) -> bool {
    name != "-" && !name.is_empty() && !state.eq_ignore_ascii_case("IDLE")
}

/// The body of a restart request, which may be empty.
#[derive(Deserialize, Default)]
pub struct RestartRequest {
    /// Restart even while a run is active.
    #[serde(default)]
    force: bool,
}

/// The `/api/v1` discovery document: every navigable relation, plus the
/// keys naming the mutations this principal may use under current server
/// policy.
pub async fn entry(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
) -> Result<Response, ServerError> {
    let affordances = Affordances::new(&state, principal.role);
    let can_control = affordances.can_control();
    let can_write = affordances.can_write_files();
    let hal = Hal::new(json!({"api_version": "v1"}))
        .link("self", "/api/v1")
        .link("qs:capabilities", "/api/v1/capabilities")
        .link("qs:health", "/health")
        .link("qs:events", "/api/v1/events")
        .link("qs:instrument-status", "/api/v1/instrument/status")
        .templated_link("qs:instrument-errors", "/api/v1/instrument/errors{?limit}")
        .templated_link(
            "qs:instrument-system-log",
            "/api/v1/instrument/system-logs/{name}",
        )
        .link("qs:instrument-power", "/api/v1/instrument/power")
        .link("qs:instrument-block", "/api/v1/instrument/block")
        .link("qs:instrument-indicator", "/api/v1/instrument/indicator")
        .link(
            "qs:instrument-indicator-off",
            "/api/v1/instrument/indicator/actions/off",
        )
        .link("qs:instrument-drawer", "/api/v1/instrument/drawer")
        .link("qs:instrument-cover", "/api/v1/instrument/cover")
        .link(
            "qs:instrument-restart",
            "/api/v1/instrument/actions/restart",
        )
        .link("qs:experiments", "/api/v1/experiments")
        .templated_link("qs:experiment", "/api/v1/experiments/{name}")
        .templated_link(
            "qs:experiment-package",
            "/api/v1/experiments/{name}/package",
        )
        .link("qs:runs", "/api/v1/runs")
        .templated_link("qs:run", "/api/v1/runs/{name}")
        .templated_link("qs:run-action", "/api/v1/runs/{name}/actions/{action}")
        .templated_link("qs:run-protocol", "/api/v1/runs/{name}/protocol")
        .templated_link("qs:run-eds", "/api/v1/runs/{name}/eds")
        .templated_link(
            "qs:run-preflight",
            "/api/v1/runs/preflight{?experiment,overwrite}",
        )
        .link("qs:current-run", "/api/v1/runs/current")
        .link("qs:current-protocol", "/api/v1/runs/current/protocol")
        .templated_link("qs:operation", "/api/v1/operations/{id}")
        .templated_link("qs:file", "/api/v1/files/{context}/{+path}")
        .templated_link("qs:directory", "/api/v1/directories/{context}/{+path}")
        .templated_link("qs:archive", "/api/v1/archives/{context}/{+path}")
        .templated_link("qs:archive-files", "/api/v1/archives/{context}")
        .link_when(state.enable_raw_scpi, "qs:scpi", "/api/v1/scpi")
        .link_when(
            state.enable_scpi_tunnel,
            "qs:scpi-tunnel",
            "/api/v1/scpi/tunnel",
        )
        .template_when(can_control, "set-power")
        .template_when(can_control, "set-block")
        .template_when(can_control, "set-indicator")
        .template_when(can_control, "indicator-off")
        .template_when(can_control, "set-drawer")
        .template_when(can_control, "set-cover")
        .template_when(can_control, "restart")
        .template_when(can_control, "start-run")
        .template_when(can_control, "run-action")
        .template_when(can_control, "preflight")
        .template_when(can_control && can_write, "replace-protocol")
        .template_when(can_write, "stage-package")
        .template_when(can_write, "delete-package")
        .template_when(can_write, "delete-experiment")
        .template_when(can_write, "put-file")
        .template_when(affordances.can_raw_scpi(), "raw-scpi");
    Ok(hal.into_response())
}

pub async fn capabilities(State(state): State<AppState>) -> Result<Response, ServerError> {
    let mut file_context_roots: Vec<FileContextRoot> = state
        .contexts
        .iter()
        .map(|(context, root)| FileContextRoot {
            root: root.to_string_lossy().into_owned(),
            context: context.clone(),
        })
        .collect();
    file_context_roots.sort_by(|a, b| {
        b.root
            .len()
            .cmp(&a.root.len())
            .then_with(|| a.root.cmp(&b.root))
            .then_with(|| a.context.cmp(&b.context))
    });
    let capabilities = CapabilitiesDto {
        api_version: "v1".to_string(),
        resources: [
            "instrument",
            "files",
            "directories",
            "archives",
            "experiments",
            "runs",
            "operations",
            "events",
        ]
        .into_iter()
        .map(String::from)
        .collect(),
        file_contexts: state.contexts.keys().cloned().collect(),
        file_context_roots,
        max_access: String::from(state.max_access.clone()).to_ascii_lowercase(),
        sse: true,
        sse_cursor_format: "epoch-sequence".to_string(),
        sse_event_context: true,
        sse_initial_snapshot: true,
        raw_scpi: state.enable_raw_scpi,
        scpi_tunnel: state.enable_scpi_tunnel,
        file_writes: state.allow_file_writes,
        controls: state.allow_controls,
    };
    Ok(Hal::new(capabilities)
        .link("self", "/api/v1/capabilities")
        .link("index", "/api/v1")
        .into_response())
}

pub async fn instrument_status(State(state): State<AppState>) -> Result<Response, ServerError> {
    match state.service.execute(InstrumentOperation::Status).await? {
        InstrumentResult::Status(status) => {
            let active = run_is_active(&status.run.name, &status.run.state);
            let run_name = status.run.name.clone();
            let hal = Hal::new(*status)
                .link("self", "/api/v1/instrument/status")
                .link("index", "/api/v1")
                .link("qs:events", "/api/v1/events")
                .templated_link("qs:instrument-errors", "/api/v1/instrument/errors{?limit}")
                .link_when(active, "qs:current-run", "/api/v1/runs/current")
                .link_when(active, "qs:run", run_url(&run_name));
            Ok(hal.into_response())
        }
        _ => Err(wrong_response_type()),
    }
}

/// The number of error log entries `GET /api/v1/instrument/errors` returns
/// when no `limit` is given.
const DEFAULT_ERROR_LOG_LIMIT: usize = 100;

#[derive(Deserialize)]
pub struct ErrorLogQueryParams {
    limit: Option<usize>,
}

/// The instrument's error log since its InstrumentServer started: the last
/// `limit` entries (default 100, `0` for all), oldest first.
pub async fn instrument_errors(
    State(state): State<AppState>,
    Query(query): Query<ErrorLogQueryParams>,
) -> Result<Response, ServerError> {
    let limit = match query.limit.unwrap_or(DEFAULT_ERROR_LOG_LIMIT) {
        0 => None,
        limit => Some(limit),
    };
    match state
        .service
        .execute(InstrumentOperation::ErrorLog { limit })
        .await?
    {
        InstrumentResult::ErrorLog(log) => Ok(Hal::new(log)
            .link("self", "/api/v1/instrument/errors")
            .link("index", "/api/v1")
            .link("qs:instrument-status", "/api/v1/instrument/status")
            .into_response()),
        _ => Err(wrong_response_type()),
    }
}

/// One of the instrument's operating system logs: `kernel` (`dmesg`) or
/// `logcat` (`logcat -d`). Reading them needs Controller access on the
/// instrument, which the server takes for the request.
pub async fn instrument_system_log(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    AxumPath(name): AxumPath<String>,
) -> Result<Response, ServerError> {
    require_role(Extension(principal), Role::Observer)?;
    let log = SystemLog::from_name(&name)
        .ok_or_else(|| ServerError::not_found(format!("no system log named {name:?}")))?;
    match state
        .service
        .execute(InstrumentOperation::SystemLog(log))
        .await?
    {
        InstrumentResult::SystemLog(log) => Ok(Hal::new(log)
            .link(
                "self",
                format!("/api/v1/instrument/system-logs/{}", encode_segment(&name)),
            )
            .link("index", "/api/v1")
            .into_response()),
        _ => Err(ServerError::internal(
            "instrument actor returned wrong response type",
        )),
    }
}

#[derive(Deserialize, serde::Serialize)]
pub struct EnabledRequest {
    enabled: bool,
}

pub async fn set_power(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    Json(request): Json<EnabledRequest>,
) -> Result<Response, ServerError> {
    require_controls(&state, principal)?;
    execute_unit(&state, InstrumentOperation::SetPower(request.enabled)).await
}

#[derive(Deserialize, serde::Serialize)]
pub struct BlockRequest {
    enabled: bool,
    target_c: Option<f64>,
}

pub async fn set_block(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    Json(request): Json<BlockRequest>,
) -> Result<Response, ServerError> {
    require_controls(&state, principal)?;
    if request.target_c.is_some_and(|value| !value.is_finite()) {
        return Err(ServerError::bad_request("target_c must be finite"));
    }
    execute_unit(
        &state,
        InstrumentOperation::SetBlock {
            enabled: request.enabled,
            target_c: request.target_c,
        },
    )
    .await
}

#[derive(Deserialize, serde::Serialize)]
pub struct IndicatorRequest {
    color: String,
    mode: String,
}

pub async fn set_indicator(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    Json(request): Json<IndicatorRequest>,
) -> Result<Response, ServerError> {
    require_controls(&state, principal)?;
    let color = StatusLedColor::try_from(request.color.as_str())
        .map_err(|_| ServerError::bad_request("invalid indicator color"))?;
    let mode = StatusLedMode::try_from(request.mode.as_str())
        .map_err(|_| ServerError::bad_request("mode must be on, blink, or off"))?;
    execute_unit(&state, InstrumentOperation::SetIndicator { color, mode }).await
}

pub async fn indicator_off(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
) -> Result<Response, ServerError> {
    require_controls(&state, principal)?;
    execute_unit(&state, InstrumentOperation::IndicatorOff).await
}

#[derive(Deserialize, serde::Serialize)]
pub struct DrawerRequest {
    position: String,
    #[serde(default = "default_true")]
    lower_cover: bool,
    #[serde(default = "default_true")]
    verify: bool,
}

pub async fn set_drawer(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    Json(request): Json<DrawerRequest>,
) -> Result<Response, ServerError> {
    require_controls(&state, principal)?;
    let open = match request.position.to_ascii_lowercase().as_str() {
        "open" => true,
        "closed" => false,
        _ => return Err(ServerError::bad_request("position must be open or closed")),
    };
    execute_unit(
        &state,
        InstrumentOperation::Drawer {
            open,
            lower_cover: request.lower_cover,
            verify: request.verify,
        },
    )
    .await
}

#[derive(Deserialize, serde::Serialize)]
pub struct CoverRequest {
    position: String,
    #[serde(default = "default_true")]
    verify: bool,
    #[serde(default)]
    ensure_drawer: bool,
}

pub async fn set_cover(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    Json(request): Json<CoverRequest>,
) -> Result<Response, ServerError> {
    require_controls(&state, principal)?;
    if !request.position.eq_ignore_ascii_case("down") {
        return Err(ServerError::bad_request(
            "only cover position down is supported",
        ));
    }
    execute_unit(
        &state,
        InstrumentOperation::CoverDown {
            verify: request.verify,
            ensure_drawer: request.ensure_drawer,
        },
    )
    .await
}

pub async fn restart(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, ServerError> {
    require_controls(&state, principal.clone())?;
    let request: RestartRequest = if body.is_empty() {
        RestartRequest::default()
    } else {
        serde_json::from_slice(&body).map_err(|error| {
            ServerError::bad_request(format!("invalid restart request: {error}"))
        })?
    };
    let fingerprint_input = if request.force {
        r#"{"force":true}"#
    } else {
        "{}"
    };
    enqueue_operation(
        &state,
        &principal,
        &headers,
        "instrument_restart",
        fingerprint_input,
        InstrumentOperation::Restart {
            force: request.force,
        },
    )
}

pub async fn get_operation(
    State(state): State<AppState>,
    AxumPath(id): AxumPath<Uuid>,
) -> Result<Response, ServerError> {
    let record = state
        .operations
        .get(id)
        .ok_or_else(|| ServerError::not_found("operation not found"))?;
    Ok((
        [(header::CACHE_CONTROL, "no-store")],
        Hal::new(record).link("self", operation_url(id)),
    )
        .into_response())
}

pub async fn events(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ServerError> {
    let stream_permit = state.events.try_open_stream().map_err(|_| {
        ServerError::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "sse_capacity",
            "too many concurrent event streams",
        )
        .retryable(true)
    })?;
    let mut last_ids = headers.get_all("last-event-id").iter();
    let last_id = match last_ids.next() {
        Some(value) => {
            if last_ids.next().is_some() {
                return Err(ServerError::bad_request(
                    "multiple Last-Event-ID headers are not supported",
                ));
            }
            Some(
                value
                    .to_str()
                    .map_err(|_| ServerError::bad_request("Last-Event-ID is not valid text"))?
                    .to_owned(),
            )
        }
        None => None,
    };
    let (replay, receiver) = state.events.replay_and_subscribe(last_id.as_deref());
    let mut initial = match replay {
        Replay::Events(events) => VecDeque::from(events),
        Replay::Reset { reason, cursor } => {
            let _snapshot_permit = state.events.try_begin_snapshot().map_err(|_| {
                ServerError::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "sse_snapshot_busy",
                    "another event snapshot is already in progress",
                )
                .retryable(true)
            })?;
            // The live receiver already buffers events after this cursor.
            let snapshot = match state.service.execute(InstrumentOperation::Status).await {
                Ok(InstrumentResult::Status(status)) => json!(status),
                Err(error) => json!({"unavailable": error.message}),
                _ => Value::Null,
            };
            VecDeque::from([state
                .events
                .reset_envelope(cursor, json!({"reason": reason, "status": snapshot}))])
        }
    };
    let stream = futures::stream::unfold(
        EventStreamState {
            initial: std::mem::take(&mut initial),
            receiver,
            shutdown: state.events.subscribe_shutdown(),
            _stream_permit: stream_permit,
        },
        |mut stream| async move {
            loop {
                if *stream.shutdown.borrow() {
                    return None;
                }
                if let Some(envelope) = stream.initial.pop_front() {
                    return Some((Ok(to_sse(envelope)), stream));
                }
                tokio::select! {
                    event = stream.receiver.recv() => match event {
                        Ok(envelope) => return Some((Ok(to_sse(envelope)), stream)),
                        Err(broadcast::error::RecvError::Lagged(_)) => {
                            // Reconnect and replay from the client's last cursor.
                            return None;
                        }
                        Err(broadcast::error::RecvError::Closed) => return None,
                    },
                    changed = stream.shutdown.changed() => {
                        if changed.is_err() || *stream.shutdown.borrow() {
                            return None;
                        }
                    }
                }
            }
        },
    );
    Ok(Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(15))))
}

struct EventStreamState {
    initial: VecDeque<Arc<EventEnvelope>>,
    receiver: broadcast::Receiver<Arc<EventEnvelope>>,
    shutdown: tokio::sync::watch::Receiver<bool>,
    _stream_permit: tokio::sync::OwnedSemaphorePermit,
}

#[derive(Serialize)]
struct SseEventData<'a> {
    timestamp: &'a chrono::DateTime<chrono::Utc>,
    data: &'a Value,
}

fn to_sse(envelope: Arc<EventEnvelope>) -> Event {
    Event::default()
        .id(&envelope.id)
        .event(&envelope.event)
        .json_data(SseEventData {
            timestamp: &envelope.timestamp,
            data: &envelope.data,
        })
        .expect("event envelope is serializable")
}

fn experiments_envelope(experiments: Vec<String>, staged: Vec<String>) -> Hal<Value> {
    Hal::new(json!({"experiments": experiments, "staged": staged}))
        .link("self", "/api/v1/experiments")
        .link("index", "/api/v1")
        .templated_link("qs:experiment", "/api/v1/experiments/{name}")
        .templated_link(
            "qs:experiment-package",
            "/api/v1/experiments/{name}/package",
        )
        .link("qs:runs", "/api/v1/runs")
}

/// Byte size of a listing envelope with empty name arrays, used to seed the
/// listing budget so its estimate stays an overestimate of the response.
fn envelope_seed<T: Serialize>(envelope: &T) -> Result<usize, ServerError> {
    serde_json::to_vec(envelope)
        .map(|bytes| bytes.len())
        .map_err(|error| {
            ServerError::internal(format!("failed to measure listing envelope: {error}"))
        })
}

async fn blocking<T: Send + 'static>(
    context: &'static str,
    task: impl FnOnce() -> Result<T, ServerError> + Send + 'static,
) -> Result<T, ServerError> {
    tokio::task::spawn_blocking(task)
        .await
        .map_err(|error| ServerError::internal(format!("{context} task failed: {error}")))?
}

pub async fn list_experiments(State(state): State<AppState>) -> Result<Response, ServerError> {
    let _transaction = state.filesystem_transaction.lock().await;
    let root = state.context_root("experiments")?.to_path_buf();
    let permit = listing_permit(&RESOURCE_LIST_JOBS, "too many resource listings are active")?;
    let seed = envelope_seed(&experiments_envelope(Vec::new(), Vec::new()))?;
    let (experiments, staged) = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let mut budget = ListBudget::new(&RESOURCE_LIST, seed);
        let experiments = collect_directory_names(&root, false, &mut budget)?;
        let staged = collect_directory_names(&root.join(package::STAGING_DIR), true, &mut budget)?;
        Ok::<_, ServerError>((experiments, staged))
    })
    .await
    .map_err(|error| ServerError::internal(format!("experiment listing task failed: {error}")))??;
    Ok(experiments_envelope(experiments, staged).into_response())
}

pub async fn get_experiment(
    State(state): State<AppState>,
    AxumPath(name): AxumPath<String>,
) -> Result<Response, ServerError> {
    package::validate_experiment_name(&name)?;
    let _transaction = state.filesystem_transaction.lock().await;
    let root = state.context_root("experiments")?.to_path_buf();
    let (working, package_etag) = blocking("experiment lookup", {
        let name = name.clone();
        move || {
            Ok((
                root.join(&name).is_dir(),
                package::package_etag(&root, &name).ok(),
            ))
        }
    })
    .await?;
    if !working && package_etag.is_none() {
        return Err(ServerError::not_found("experiment not found"));
    }
    let has_package = package_etag.is_some();
    let hal = Hal::new(json!({
        "name": name,
        "working": working,
        "package_etag": package_etag,
    }))
    .link("self", experiment_url(&name))
    .link("collection", "/api/v1/experiments")
    .link_when(has_package, "qs:experiment-package", package_url(&name))
    .link_when(working, "qs:run", run_url(&name))
    .link_when(working, "qs:directory", experiment_directory_url(&name));
    Ok(hal.into_response())
}

pub async fn put_package(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    AxumPath(name): AxumPath<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, ServerError> {
    require_role(Extension(principal), Role::Controller)?;
    state.require_file_writes()?;
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    if !content_type
        .split(';')
        .next()
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("application/zip"))
    {
        return Err(ServerError::bad_request(
            "Content-Type must be application/zip",
        ));
    }
    let root = state.context_root("experiments")?.to_path_buf();
    let transaction = state.filesystem_transaction.clone().lock_owned().await;
    let staged = package::stage_package(root, name, body, transaction).await?;
    let self_url = package_url(&staged.name);
    let experiment = experiment_url(&staged.name);
    Ok((
        StatusCode::CREATED,
        [
            (header::ETAG, staged.etag.clone()),
            (header::LOCATION, self_url.clone()),
        ],
        Hal::new(staged)
            .link("self", self_url)
            .link("qs:experiment", experiment),
    )
        .into_response())
}

pub async fn get_package(
    State(state): State<AppState>,
    AxumPath(name): AxumPath<String>,
) -> Result<Response, ServerError> {
    let transaction = state.filesystem_transaction.lock().await;
    let root = package::staged_path(state.context_root("experiments")?, &name)?;
    // An open handle keeps its bytes if the package is replaced after the lock is released.
    let file = crate::file::open_file(&root.join(package::PACKAGE_FILE))
        .await
        .map_err(|error| {
            if error.status == StatusCode::NOT_FOUND {
                ServerError::not_found("staged experiment package not found")
            } else {
                error
            }
        })?;
    let etag = tokio::fs::read_to_string(root.join(package::PACKAGE_ETAG_FILE))
        .await
        .map_err(|_| ServerError::not_found("staged experiment package ETag not found"))?;
    drop(transaction);
    let etag = HeaderValue::from_str(etag.trim())
        .map_err(|_| ServerError::internal("stored package ETag is not a valid header value"))?;
    let mut response = crate::file::serve_open_bounded_file(
        file,
        package::MAX_COMPRESSED as u64,
        "application/zip",
    )
    .await?;
    response.headers_mut().insert(header::ETAG, etag);
    Ok(response)
}

pub async fn delete_package(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    AxumPath(name): AxumPath<String>,
    headers: HeaderMap,
) -> Result<StatusCode, ServerError> {
    require_role(Extension(principal), Role::Controller)?;
    state.require_file_writes()?;
    let expected = headers
        .get(header::IF_MATCH)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| ServerError::bad_request("If-Match header is required"))?;
    let expected = expected.to_string();
    let root = state.context_root("experiments")?.to_path_buf();
    let transaction = state.filesystem_transaction.clone().lock_owned().await;
    blocking("package delete", move || {
        let _transaction = transaction;
        package::delete_staged_package(&root, &name, &expected)
    })
    .await?;
    Ok(StatusCode::NO_CONTENT)
}

pub async fn delete_experiment(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    AxumPath(name): AxumPath<String>,
) -> Result<StatusCode, ServerError> {
    require_role(Extension(principal), Role::Controller)?;
    state.require_file_writes()?;
    package::validate_experiment_name(&name)?;
    execute_unit(
        &state,
        InstrumentOperation::DeleteExperiment {
            name,
            experiments_root: state.context_root("experiments")?.to_path_buf(),
        },
    )
    .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Debug, Deserialize)]
pub struct RunsQuery {
    location: Option<String>,
}

fn runs_envelope(can_control: bool, location: &str, runs: Vec<String>) -> Hal<Value> {
    let alternate = if location == "working" {
        "completed"
    } else {
        "working"
    };
    let mut hal = Hal::new(json!({"location": location, "runs": runs}))
        .link("self", format!("/api/v1/runs?location={location}"))
        .link("alternate", format!("/api/v1/runs?location={alternate}"))
        .link("index", "/api/v1")
        .templated_link("qs:run", "/api/v1/runs/{name}");
    if can_control {
        hal = hal.templated_link(
            "qs:run-preflight",
            "/api/v1/runs/preflight{?experiment,overwrite}",
        );
    }
    hal
}

pub async fn list_runs(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    Query(query): Query<RunsQuery>,
) -> Result<Response, ServerError> {
    let location = query.location.as_deref().unwrap_or("working").to_string();
    let (context, strip_eds) = match location.as_str() {
        "working" => ("experiments", false),
        "completed" => ("public_run_complete", true),
        _ => {
            return Err(ServerError::bad_request(
                "location must be working or completed",
            ))
        }
    };
    let can_control = Affordances::new(&state, principal.role).can_control();
    let _transaction = state.filesystem_transaction.lock().await;
    let root = state.context_root(context)?.to_path_buf();
    let permit = listing_permit(&RESOURCE_LIST_JOBS, "too many resource listings are active")?;
    let seed = envelope_seed(&runs_envelope(can_control, &location, Vec::new()))?;
    let runs = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let mut budget = ListBudget::new(&RESOURCE_LIST, seed);
        collect_run_names(&root, strip_eds, &mut budget)
    })
    .await
    .map_err(|error| ServerError::internal(format!("run listing task failed: {error}")))??;
    Ok(runs_envelope(can_control, &location, runs).into_response())
}

pub async fn current_run(State(state): State<AppState>) -> Result<Response, ServerError> {
    match state
        .service
        .execute(InstrumentOperation::RunStatus)
        .await?
    {
        InstrumentResult::RunStatus(status) => {
            let active = run_is_active(&status.name, &status.state);
            let name = status.name.clone();
            let hal = Hal::new(status)
                .link("self", "/api/v1/runs/current")
                .link("index", "/api/v1")
                .link("qs:current-protocol", "/api/v1/runs/current/protocol")
                .link_when(active, "qs:run", run_url(&name));
            Ok(hal.into_response())
        }
        _ => Err(wrong_response_type()),
    }
}

pub async fn current_protocol(State(state): State<AppState>) -> Result<Response, ServerError> {
    match state
        .service
        .execute(InstrumentOperation::RunningProtocol)
        .await?
    {
        InstrumentResult::RunningProtocol(protocol) => Ok(Hal::new(protocol)
            .link("self", "/api/v1/runs/current/protocol")
            .link("index", "/api/v1")
            .link("qs:current-run", "/api/v1/runs/current")
            .into_response()),
        _ => Err(wrong_response_type()),
    }
}

pub async fn get_run(
    State(state): State<AppState>,
    AxumPath(name): AxumPath<String>,
) -> Result<Response, ServerError> {
    package::validate_experiment_name(&name)?;
    let working = tokio::fs::metadata(state.context_root("experiments")?.join(&name))
        .await
        .is_ok_and(|metadata| metadata.is_dir());
    let completed = tokio::fs::metadata(
        state
            .context_root("public_run_complete")?
            .join(format!("{name}.eds")),
    )
    .await
    .is_ok_and(|metadata| metadata.is_file());
    if !working && !completed {
        return Err(
            ServerError::new(StatusCode::NOT_FOUND, "run_not_found", "run not found")
                .details(json!({"name": name})),
        );
    }
    let hal = Hal::new(json!({"name": name, "working": working, "completed": completed}))
        .link("self", run_url(&name))
        .link("collection", "/api/v1/runs")
        .link_when(completed, "qs:run-eds", format!("{}/eds", run_url(&name)))
        .link_when(working, "qs:experiment", experiment_url(&name))
        .link_when(working, "qs:run-protocol", run_protocol_url(&name))
        .link_when(working, "qs:directory", experiment_directory_url(&name));
    Ok(hal.into_response())
}

#[derive(Debug, Deserialize)]
pub struct PreflightQuery {
    experiment: String,
    overwrite: String,
}

pub async fn preflight_run(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    Query(query): Query<PreflightQuery>,
) -> Result<Response, ServerError> {
    require_controls(&state, principal)?;
    package::validate_experiment_name(&query.experiment)?;
    let overwrite = parse_overwrite(&query.overwrite)?;
    execute_unit(
        &state,
        InstrumentOperation::PreflightRun(PreflightRunInput {
            experiment: query.experiment,
            overwrite,
            experiments_root: state.context_root("experiments")?.to_path_buf(),
            completed_root: state.context_root("public_run_complete")?.to_path_buf(),
        }),
    )
    .await
}

pub async fn start_run(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    headers: HeaderMap,
    Json(request): Json<StartRunRequest>,
) -> Result<Response, ServerError> {
    require_controls(&state, principal.clone())?;
    let fingerprint_input = serde_json::to_string(&request).map_err(|error| {
        ServerError::internal(format!("cannot fingerprint start request: {error}"))
    })?;
    let key = idempotency_key(&headers)?;
    let fingerprint = sha256_hex(fingerprint_input.as_bytes());
    if let Some(record) = state
        .operations
        .existing("run_start", &principal, key, &fingerprint)?
    {
        return Ok(accepted_operation(record));
    }
    let experiments_root = state.context_root("experiments")?.to_path_buf();
    let staged_root = package::staged_path(&experiments_root, &request.experiment)?;
    // Bind the accepted ETag and snapshot to the same package bytes.
    let package_bytes = tokio::fs::read(staged_root.join(package::PACKAGE_FILE))
        .await
        .map_err(|_| ServerError::not_found("staged experiment package not found"))?;
    let actual_etag = package::etag_for_package(&package_bytes);
    if actual_etag != request.package_etag {
        return Err(ServerError::conflict(format!(
            "package ETag mismatch: current value is {actual_etag}"
        )));
    }
    let overwrite = parse_overwrite(&request.overwrite)?;
    // Queue an immutable snapshot outside all public file contexts.
    let default_root = experiments_root
        .parent()
        .ok_or_else(|| ServerError::internal("experiments context has no parent"))?
        .to_path_buf();
    let snapshot_parent = default_root.parent().ok_or_else(|| {
        ServerError::internal(
            "cannot create a private start snapshot outside the default file context",
        )
    })?;
    let snapshot_root =
        snapshot_parent.join(format!(".qslib-server-start-input-{}", Uuid::new_v4()));
    let snapshot_package = package::stage_package(
        snapshot_root.clone(),
        request.experiment.clone(),
        Bytes::from(package_bytes),
        (),
    )
    .await?;
    let staged_root = package::staged_path(&snapshot_root, &request.experiment)?;
    let staged = AcceptedPackageSnapshot::new(staged_root, snapshot_root.clone());
    if snapshot_package.etag != actual_etag {
        return Err(ServerError::internal(
            "accepted package snapshot did not retain its content digest",
        ));
    }
    let (protocol, protocol_scpi) = blocking("protocol load", {
        let snapshot_root = snapshot_root.clone();
        let experiment = request.experiment.clone();
        move || package::load_protocol(&snapshot_root, &experiment)
    })
    .await?;
    enqueue_operation(
        &state,
        &principal,
        &headers,
        "run_start",
        &fingerprint_input,
        InstrumentOperation::StartRun(StartRunInput {
            experiment: request.experiment,
            overwrite,
            require_exclusive: request.require_exclusive,
            require_drawer_check: request.require_drawer_check,
            experiments_root,
            completed_root: state.context_root("public_run_complete")?.to_path_buf(),
            staged,
            protocol_scpi,
            protocol_name: protocol.name,
            sample_volume: protocol.sample_volume,
            run_mode: protocol.run_mode,
        }),
    )
}

fn parse_overwrite(value: &str) -> Result<OverwriteMode, ServerError> {
    Ok(match value {
        "false" => OverwriteMode::False,
        "true" => OverwriteMode::True,
        "incomplete" => OverwriteMode::Incomplete,
        _ => {
            return Err(ServerError::bad_request(
                "overwrite must be false, true, or incomplete",
            ))
        }
    })
}

pub async fn run_action(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    AxumPath((name, action)): AxumPath<(String, String)>,
    headers: HeaderMap,
) -> Result<Response, ServerError> {
    require_controls(&state, principal.clone())?;
    package::validate_experiment_name(&name)?;
    let operation = match action.as_str() {
        "pause" => InstrumentOperation::Pause { name: name.clone() },
        "resume" => InstrumentOperation::Resume { name: name.clone() },
        "stop" => InstrumentOperation::Stop { name: name.clone() },
        "abort" => InstrumentOperation::Abort { name: name.clone() },
        "compile" => InstrumentOperation::Compile {
            name: name.clone(),
            experiments_root: state.context_root("experiments")?.to_path_buf(),
            completed_root: state.context_root("public_run_complete")?.to_path_buf(),
        },
        _ => return Err(ServerError::not_found("unknown run action")),
    };
    enqueue_operation(
        &state,
        &principal,
        &headers,
        &format!("run_{action}"),
        &format!("{name}:{action}"),
        operation,
    )
}

#[derive(Deserialize)]
pub struct ProtocolUpdateRequest {
    /// Exact protocol definition sent to InstrumentServer.
    scpi: String,
    /// Android display document; never an executable protocol source.
    tcprotocol_xml: String,
    /// Exact QSLib document persisted with the run.
    qsl_tcprotocol_xml: String,
}

/// Return the display protocol stored for a named run.
///
/// This keeps the pre-0.16 read form of the named protocol resource working
/// while new clients use `GET /runs/current/protocol` for the authoritative
/// SCPI definition held by InstrumentServer.
pub async fn get_protocol(
    State(state): State<AppState>,
    AxumPath(name): AxumPath<String>,
) -> Result<Response, ServerError> {
    package::validate_experiment_name(&name)?;
    let experiments = state.context_root("experiments")?;
    let working = experiments.join(&name);
    let staged = package::staged_path(experiments, &name)?;
    let _transaction = state.filesystem_transaction.lock().await;
    let bytes = blocking("protocol read", move || {
        let path = [working, staged]
            .into_iter()
            .map(|root| root.join("apldbio/sds/tcprotocol.xml"))
            .find(|path| path.is_file())
            .ok_or_else(|| ServerError::not_found("protocol not found"))?;
        std::fs::read(path)
            .map_err(|error| ServerError::internal(format!("failed to read protocol: {error}")))
    })
    .await?;
    Ok(([(header::CONTENT_TYPE, "application/xml")], bytes).into_response())
}

pub async fn put_protocol(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    AxumPath(name): AxumPath<String>,
    Json(request): Json<ProtocolUpdateRequest>,
) -> Result<Response, ServerError> {
    require_controls(&state, principal)?;
    state.require_file_writes()?;
    package::validate_experiment_name(&name)?;
    let protocol = ProtocolDefinition::new(request.scpi.clone())
        .map_err(|error| ServerError::bad_request(format!("invalid protocol SCPI: {error}")))?;
    package::validate_xml_document(&request.tcprotocol_xml, "tcprotocol_xml")?;
    package::validate_xml_document(&request.qsl_tcprotocol_xml, "qsl_tcprotocol_xml")?;
    let embedded_scpi = scpi_from_qsl_xml(&request.qsl_tcprotocol_xml).ok_or_else(|| {
        ServerError::bad_request("qsl_tcprotocol_xml has no QSLibProtocolCommand")
    })?;
    if embedded_scpi != request.scpi {
        return Err(ServerError::bad_request(
            "qsl_tcprotocol_xml does not contain the submitted SCPI exactly",
        ));
    }
    let root = state
        .context_root("experiments")?
        .join(&name)
        .join("apldbio/sds");
    execute_unit(
        &state,
        InstrumentOperation::ReplaceProtocol {
            name: name.clone(),
            root,
            protocol,
            tcprotocol_xml: request.tcprotocol_xml.into_bytes().into(),
            qsl_tcprotocol_xml: request.qsl_tcprotocol_xml.into_bytes().into(),
        },
    )
    .await?;
    Ok(Hal::new(json!({"name": name}))
        .link("self", run_protocol_url(&name))
        .link("qs:run", run_url(&name))
        .into_response())
}

pub async fn get_eds(
    State(state): State<AppState>,
    AxumPath(name): AxumPath<String>,
) -> Result<Response, ServerError> {
    package::validate_experiment_name(&name)?;
    let path = state
        .context_root("public_run_complete")?
        .join(format!("{name}.eds"));
    match crate::file::serve_bounded_file(&path, MAX_EDS_BYTES, "application/zip").await {
        Err(error) if error.status == StatusCode::NOT_FOUND => {
            Err(
                ServerError::new(StatusCode::NOT_FOUND, "run_not_found", "EDS not found")
                    .details(json!({"name": name})),
            )
        }
        result => result,
    }
}

fn wrong_response_type() -> ServerError {
    ServerError::internal("instrument actor returned wrong response type")
}

async fn execute_unit(
    state: &AppState,
    operation: InstrumentOperation,
) -> Result<Response, ServerError> {
    match state.service.execute(operation).await? {
        InstrumentResult::Unit => Ok(StatusCode::NO_CONTENT.into_response()),
        _ => Err(wrong_response_type()),
    }
}

fn require_controls(state: &AppState, principal: Principal) -> Result<(), ServerError> {
    require_role(Extension(principal), Role::Controller)?;
    require_control_policy(state)
}

fn require_control_policy(state: &AppState) -> Result<(), ServerError> {
    if !state.allow_controls {
        return Err(ServerError::forbidden(
            "instrument controls are disabled by server policy",
        ));
    }
    Ok(())
}

fn idempotency_key(headers: &HeaderMap) -> Result<&str, ServerError> {
    headers
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| ServerError::bad_request("Idempotency-Key header is required"))
}

fn enqueue_operation(
    state: &AppState,
    principal: &Principal,
    headers: &HeaderMap,
    kind: &str,
    fingerprint_input: &str,
    operation: InstrumentOperation,
) -> Result<Response, ServerError> {
    let key = idempotency_key(headers)?;
    let fingerprint = sha256_hex(fingerprint_input.as_bytes());
    match state.operations.create(kind, principal, key, fingerprint)? {
        CreateOperation::Existing(record) => Ok(accepted_operation(record)),
        CreateOperation::New(record) => {
            let enqueued = match state.service.enqueue(operation) {
                Ok(enqueued) => enqueued,
                Err(error) => {
                    state.operations.failed(record.id, error.clone());
                    return Err(error);
                }
            };
            let store = state.operations.clone();
            let operation_id = record.id;
            tokio::spawn(async move {
                if enqueued.started.await.is_ok() {
                    store.running(operation_id);
                }
                match enqueued.response.await {
                    Ok(Ok(_)) => store.succeeded(operation_id, json!({})),
                    Ok(Err(error)) => store.failed(operation_id, error),
                    Err(_) => store.failed(
                        operation_id,
                        ServerError::unavailable("instrument actor dropped operation")
                            .outcome("unknown"),
                    ),
                }
            });
            Ok(accepted_operation(record))
        }
    }
}

/// One 202 shape for new and replayed operations: a Location poll target and
/// an uncacheable operation record.
fn accepted_operation(record: crate::operation::OperationRecord) -> Response {
    let self_url = operation_url(record.id);
    (
        StatusCode::ACCEPTED,
        [
            (header::CACHE_CONTROL, "no-store".to_string()),
            (header::LOCATION, self_url.clone()),
        ],
        Hal::new(record).link("self", self_url),
    )
        .into_response()
}

fn collect_directory_names(
    root: &std::path::Path,
    include_hidden: bool,
    budget: &mut ListBudget,
) -> Result<Vec<String>, ServerError> {
    let entries = match std::fs::read_dir(root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => {
            return Err(ServerError::internal(format!(
                "failed to list experiments: {error}"
            )))
        }
    };
    let mut output = Vec::new();
    for entry in entries {
        budget.visit()?;
        let entry = entry.map_err(|error| {
            ServerError::internal(format!("failed to list experiments: {error}"))
        })?;
        if entry.file_type().map(|kind| kind.is_dir()).unwrap_or(false) {
            let name = entry.file_name().to_string_lossy().into_owned();
            if include_hidden || !name.starts_with('.') {
                budget.add(&name)?;
                output.push(name);
            }
        }
    }
    output.sort();
    Ok(output)
}

fn collect_run_names(
    root: &std::path::Path,
    strip_eds: bool,
    budget: &mut ListBudget,
) -> Result<Vec<String>, ServerError> {
    let entries = match std::fs::read_dir(root) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => {
            return Err(ServerError::internal(format!(
                "failed to list runs: {error}"
            )))
        }
    };
    let mut output = Vec::new();
    for entry in entries {
        budget.visit()?;
        let entry = entry
            .map_err(|error| ServerError::internal(format!("failed to list runs: {error}")))?;
        let kind = entry
            .file_type()
            .map_err(|error| ServerError::internal(format!("failed to inspect run: {error}")))?;
        let mut name = entry.file_name().to_string_lossy().into_owned();
        if strip_eds {
            if !kind.is_file() || !name.to_ascii_lowercase().ends_with(".eds") {
                continue;
            }
            name.truncate(name.len() - 4);
        } else if !kind.is_dir() || name.starts_with('.') {
            continue;
        }
        budget.add(&name)?;
        output.push(name);
    }
    output.sort();
    Ok(output)
}

fn default_true() -> bool {
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::unit_test_state;
    use std::io::Write;

    fn principal(name: &str, role: Role) -> Principal {
        Principal {
            name: name.to_string(),
            role,
        }
    }

    #[test]
    fn resource_name_budget_bounds_work_and_response_size() {
        let mut work = ListBudget::new(&RESOURCE_LIST, 0);
        for _ in 0..MAX_RESOURCE_LIST_ENTRIES {
            work.visit().unwrap();
        }
        let error = work.visit().unwrap_err();
        assert_eq!(error.status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(error.code, "listing_too_large");
        assert_eq!(error.message, "resource listing exceeds 20000 entries");

        let mut response = ListBudget::new(&RESOURCE_LIST, MAX_RESOURCE_LIST_BYTES);
        let error = response.add("run").unwrap_err();
        assert_eq!(error.status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(error.code, "listing_too_large");
        assert_eq!(error.message, "resource listing exceeds 4194304 bytes");
    }

    fn package_bytes(marker: &str) -> Bytes {
        const PROTOCOL: &str = "<TCProtocol><ProtocolName>demo</ProtocolName><SampleVolume>20</SampleVolume><RunMode>Standard</RunMode></TCProtocol>";
        const QSL_PROTOCOL: &str = r#"<QSTCProtocol><QSLibProtocolCommand>PROT -volume=20 -runmode=standard demo &lt;multiline.protocol&gt;
    STAGE 1 S &lt;multiline.stage&gt;
        STEP 1 &lt;multiline.step&gt;
            RAMP 60
            HOLD 10
        &lt;/multiline.step&gt;
    &lt;/multiline.stage&gt;
&lt;/multiline.protocol&gt;</QSLibProtocolCommand></QSTCProtocol>"#;
        let cursor = std::io::Cursor::new(Vec::new());
        let mut archive = zip::ZipWriter::new(cursor);
        for (name, contents) in [
            ("apldbio/sds/experiment.xml", "<Experiment/>"),
            ("apldbio/sds/tcprotocol.xml", PROTOCOL),
            ("apldbio/sds/qsl-tcprotocol.xml", QSL_PROTOCOL),
            ("marker.txt", marker),
        ] {
            archive
                .start_file(name, zip::write::SimpleFileOptions::default())
                .unwrap();
            archive.write_all(contents.as_bytes()).unwrap();
        }
        Bytes::from(archive.finish().unwrap().into_inner())
    }

    #[tokio::test]
    async fn package_read_and_stale_delete_are_serialized_with_replacement() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("experiments")).unwrap();
        let state = unit_test_state(root.path());
        let experiments = state.context_root("experiments").unwrap().to_path_buf();
        let old_bytes = package_bytes("old");
        let old = package::stage_package(
            experiments.clone(),
            "race".to_string(),
            old_bytes.clone(),
            (),
        )
        .await
        .unwrap();
        let replacement_bytes = package_bytes("new");

        let held = state.filesystem_transaction.lock().await;
        let mut read = Box::pin(get_package(
            State(state.clone()),
            AxumPath("race".to_string()),
        ));
        assert!(matches!(
            futures::poll!(&mut read),
            std::task::Poll::Pending
        ));

        let mut content_headers = HeaderMap::new();
        content_headers.insert(header::CONTENT_TYPE, "application/zip".parse().unwrap());
        let mut replace = Box::pin(put_package(
            State(state.clone()),
            Extension(principal("controller", Role::Controller)),
            AxumPath("race".to_string()),
            content_headers,
            replacement_bytes.clone(),
        ));
        assert!(matches!(
            futures::poll!(&mut replace),
            std::task::Poll::Pending
        ));

        let mut delete_headers = HeaderMap::new();
        delete_headers.insert(header::IF_MATCH, old.etag.parse().unwrap());
        let mut stale_delete = Box::pin(delete_package(
            State(state.clone()),
            Extension(principal("controller", Role::Controller)),
            AxumPath("race".to_string()),
            delete_headers,
        ));
        assert!(matches!(
            futures::poll!(&mut stale_delete),
            std::task::Poll::Pending
        ));
        drop(held);

        let old_response = read.await.unwrap();
        assert_eq!(
            old_response.headers()[header::ETAG].to_str().unwrap(),
            old.etag
        );
        assert_eq!(
            axum::body::to_bytes(old_response.into_body(), old_bytes.len())
                .await
                .unwrap(),
            old_bytes
        );
        assert_eq!(replace.await.unwrap().status(), StatusCode::CREATED);
        assert_eq!(stale_delete.await.unwrap_err().status, StatusCode::CONFLICT);
        let (stored, new_etag) = package::read_package(&experiments, "race").unwrap();
        assert_eq!(stored, replacement_bytes);
        assert_ne!(new_etag, old.etag);
    }

    #[tokio::test]
    async fn package_read_without_its_etag_is_not_found() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join("experiments")).unwrap();
        let state = unit_test_state(root.path());
        let experiments = state.context_root("experiments").unwrap().to_path_buf();
        package::stage_package(
            experiments.clone(),
            "demo".to_string(),
            package_bytes("x"),
            (),
        )
        .await
        .unwrap();
        std::fs::remove_file(
            package::staged_path(&experiments, "demo")
                .unwrap()
                .join(".qslib-package.etag"),
        )
        .unwrap();

        let error = get_package(State(state), AxumPath("demo".to_string()))
            .await
            .unwrap_err();
        assert_eq!(error.status, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn protocol_read_waits_for_the_filesystem_transaction() {
        let root = tempfile::tempdir().unwrap();
        let sds = root.path().join("experiments/demo/apldbio/sds");
        std::fs::create_dir_all(&sds).unwrap();
        std::fs::write(sds.join("tcprotocol.xml"), b"<TCProtocol/>").unwrap();
        let state = unit_test_state(root.path());

        let held = state.filesystem_transaction.lock().await;
        let mut read = Box::pin(get_protocol(
            State(state.clone()),
            AxumPath("demo".to_string()),
        ));
        assert!(matches!(
            futures::poll!(&mut read),
            std::task::Poll::Pending
        ));
        drop(held);

        let response = read.await.unwrap();
        assert_eq!(
            axum::body::to_bytes(response.into_body(), 1024)
                .await
                .unwrap(),
            "<TCProtocol/>"
        );
    }
}
