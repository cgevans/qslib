//! Single-connection managed InstrumentServer actor.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::http::StatusCode;
use chrono::{DateTime, Utc};
use futures::StreamExt;
use qslib_core::com::{
    abort_failed_after_run_aborted, CommandError, QSConnection, ABORT_RUN_TIMEOUT,
};
use qslib_core::commands::{
    AbortRun, AccessLevel, AccessLevelSet, AccessState, AccessStateQuery, BlockQuery, BlockSet,
    CommandBuilder, CommandReceiver, ControlZonesQuery, CoverDown, CoverPosition,
    CoverPositionQuery, DrawerClose, DrawerOpen, DrawerStatus, DrawerStatusQuery, ErrorCountQuery,
    ErrorLogQuery, ExperimentCollected, ExperimentCompile, ExperimentNew, FileMove,
    MachineStatusQuery, OkParseError, PauseRun, PowerQuery, PowerSet, ReceiveNextResponseError,
    ReceiveOkResponseError, RemainingTimeQuery, ResumeRun, RunStart, RunStatus, RunStatusQuery,
    RunningProtocolBodyQuery, RunningProtocolMetadataQuery, StatusLedColor, StatusLedMode,
    StatusLedOff, StatusLedQuery, StatusLedSet, StopRequestedQuery, StopRun, Subscribe, SystemLog,
    SystemLogQuery,
};
use qslib_core::parser::{ErrorResponse, LogMessage, OkResponse};
use serde::Serialize;
use serde_json::{json, Value};
use tokio::sync::{mpsc, oneshot, watch};
use tokio_stream::wrappers::BroadcastStream;
use tracing::{debug, info, warn};

use crate::error::ServerError;
use crate::events::EventHub;
use crate::fsutil::{existing_paths, path_present, remove_path_raw, restore_path_checked};
use crate::start_files::StartRunFiles;
use qslib_core::protocol_validation::ProtocolDefinition;
use qslib_core::server_api::{
    AccessDto, ErrorLogDto, ErrorLogEntryDto, InstrumentStatusDto, RunStatusDto,
    RunningProtocolDto, SystemLogDto,
};

const CONNECT_DEADLINE: Duration = Duration::from_secs(10);
const QUERY_DEADLINE: Duration = Duration::from_secs(10);
const CONTROL_DEADLINE: Duration = Duration::from_secs(30);
const RUN_CLEANUP_TIMEOUT: Duration = Duration::from_secs(30);
const INSTRUMENT_EVENT_BUFFER: usize = 4096;
/// The most Fatal error log entries the instrument status carries.
const STATUS_FATAL_ERRORS: usize = 10;

#[derive(Debug, Clone)]
pub struct ServiceConfig {
    pub target: SocketAddr,
    pub password: Option<String>,
    pub max_access: AccessLevel,
    pub queue_capacity: usize,
    pub filesystem_transaction: Arc<tokio::sync::Mutex<()>>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct ServiceHealth {
    pub ready: bool,
    pub generation: u64,
    pub current_access: Option<AccessDto>,
    pub last_successful_command: Option<DateTime<Utc>>,
    pub reconnect_count: u64,
}

/// Record the access the managed connection now holds and publish the health.
fn publish_access(
    health: &mut ServiceHealth,
    health_sender: &watch::Sender<ServiceHealth>,
    level: AccessLevel,
    exclusive: bool,
) {
    health.current_access = Some(
        AccessState {
            level,
            exclusive,
            stealth: false,
        }
        .into(),
    );
    let _ = health_sender.send(health.clone());
}

#[derive(Debug, Clone)]
pub enum InstrumentOperation {
    Status,
    RunStatus,
    RunningProtocol,
    SetPower(bool),
    SetBlock {
        enabled: bool,
        target_c: Option<f64>,
    },
    SetIndicator {
        color: StatusLedColor,
        mode: StatusLedMode,
    },
    IndicatorOff,
    Drawer {
        open: bool,
        lower_cover: bool,
        verify: bool,
    },
    CoverDown {
        verify: bool,
        ensure_drawer: bool,
    },
    Pause {
        name: String,
    },
    Resume {
        name: String,
    },
    Stop {
        name: String,
    },
    Abort {
        name: String,
    },
    StartRun(StartRunInput),
    PreflightRun(PreflightRunInput),
    Compile {
        name: String,
        experiments_root: std::path::PathBuf,
        completed_root: std::path::PathBuf,
    },
    DeleteExperiment {
        name: String,
        experiments_root: std::path::PathBuf,
    },
    ReplaceProtocol {
        name: String,
        root: std::path::PathBuf,
        protocol: ProtocolDefinition,
        tcprotocol_xml: Arc<[u8]>,
        qsl_tcprotocol_xml: Arc<[u8]>,
    },
    /// Restart the InstrumentServer; refused during a run unless `force`.
    Restart {
        force: bool,
    },
    /// Read the last `limit` error log entries, or all of them.
    ErrorLog {
        limit: Option<usize>,
    },
    /// Read one of the operating system's logs.
    SystemLog(SystemLog),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverwriteMode {
    False,
    True,
    Incomplete,
}

#[derive(Debug, Clone)]
pub struct StartRunInput {
    pub experiment: String,
    pub overwrite: OverwriteMode,
    pub require_exclusive: bool,
    pub require_drawer_check: bool,
    pub experiments_root: std::path::PathBuf,
    pub completed_root: std::path::PathBuf,
    pub staged: AcceptedPackageSnapshot,
    pub protocol_scpi: String,
    pub protocol_name: String,
    pub sample_volume: f64,
    pub run_mode: String,
}

/// Immutable package input retained for the lifetime of a queued start.
#[derive(Debug, Clone)]
pub struct AcceptedPackageSnapshot {
    staged_root: std::path::PathBuf,
    _cleanup: Arc<AcceptedPackageCleanup>,
}

impl AcceptedPackageSnapshot {
    pub fn new(staged_root: std::path::PathBuf, cleanup_root: std::path::PathBuf) -> Self {
        Self {
            staged_root,
            _cleanup: Arc::new(AcceptedPackageCleanup {
                root: cleanup_root,
                retained: AtomicBool::new(false),
            }),
        }
    }

    fn staged_root(&self) -> &std::path::Path {
        &self.staged_root
    }

    fn retain(&self) -> &std::path::Path {
        self._cleanup.retained.store(true, Ordering::Release);
        &self._cleanup.root
    }
}

#[derive(Debug)]
struct AcceptedPackageCleanup {
    root: std::path::PathBuf,
    retained: AtomicBool,
}

impl Drop for AcceptedPackageCleanup {
    fn drop(&mut self) {
        if self.retained.load(Ordering::Acquire) {
            return;
        }
        let root = self.root.clone();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            drop(runtime.spawn_blocking(move || cleanup_accepted_package(root)));
        } else {
            cleanup_accepted_package(root);
        }
    }
}

fn cleanup_accepted_package(root: std::path::PathBuf) {
    if let Err(error) = remove_path_raw(&root) {
        warn!(
            path = %root.display(),
            %error,
            "could not remove accepted package snapshot"
        );
    }
}

#[derive(Debug, Clone)]
pub struct PreflightRunInput {
    pub experiment: String,
    pub overwrite: OverwriteMode,
    pub experiments_root: std::path::PathBuf,
    pub completed_root: std::path::PathBuf,
}

impl InstrumentOperation {
    fn required_access(&self) -> AccessLevel {
        match self {
            Self::Status
            | Self::RunStatus
            | Self::RunningProtocol
            | Self::PreflightRun(_)
            | Self::ErrorLog { .. } => AccessLevel::Observer,
            Self::Restart { .. } | Self::SystemLog(_) => AccessLevel::Controller,
            _ => AccessLevel::Controller,
        }
    }

    fn exclusive(&self) -> bool {
        matches!(
            self,
            Self::Pause { .. } | Self::Resume { .. } | Self::Stop { .. } | Self::Abort { .. }
        ) || matches!(self, Self::StartRun(input) if input.require_exclusive)
    }

    fn read_only(&self) -> bool {
        matches!(
            self,
            Self::Status
                | Self::RunStatus
                | Self::RunningProtocol
                | Self::PreflightRun(_)
                | Self::ErrorLog { .. }
                | Self::SystemLog(_)
        )
    }

    fn reads_or_mutates_filesystem(&self) -> bool {
        matches!(
            self,
            Self::StartRun(_)
                | Self::PreflightRun(_)
                | Self::Compile { .. }
                | Self::DeleteExperiment { .. }
                | Self::ReplaceProtocol { .. }
        )
    }

    fn deadline(&self) -> Duration {
        match self {
            Self::Status
            | Self::RunStatus
            | Self::RunningProtocol
            | Self::PreflightRun(_)
            | Self::ErrorLog { .. } => QUERY_DEADLINE,
            Self::StartRun(_) => Duration::from_secs(120),
            Self::Abort { .. } => ABORT_RUN_TIMEOUT,
            Self::Compile { .. } => Duration::from_secs(10 * 60),
            _ => CONTROL_DEADLINE,
        }
    }
}

#[derive(Debug, Clone)]
pub enum InstrumentResult {
    Status(Box<InstrumentStatusDto>),
    RunStatus(RunStatusDto),
    RunningProtocol(RunningProtocolDto),
    ErrorLog(ErrorLogDto),
    SystemLog(SystemLogDto),
    Unit,
}

struct Job {
    operation: InstrumentOperation,
    started: Option<oneshot::Sender<()>>,
    response: oneshot::Sender<Result<InstrumentResult, ServerError>>,
    attempt: u8,
}

pub struct EnqueuedOperation {
    pub started: oneshot::Receiver<()>,
    pub response: oneshot::Receiver<Result<InstrumentResult, ServerError>>,
}

/// Cloneable queue handle. Only the actor task ever owns a [`QSConnection`].
#[derive(Clone)]
pub struct InstrumentService {
    sender: mpsc::Sender<Job>,
    health: watch::Receiver<ServiceHealth>,
    events: EventHub,
    shutdown: watch::Sender<bool>,
    stopped: watch::Receiver<bool>,
}

impl InstrumentService {
    pub(crate) fn spawn(config: ServiceConfig, events: EventHub) -> Self {
        let (sender, receiver) = mpsc::channel(config.queue_capacity.max(1));
        let (health_sender, health) = watch::channel(ServiceHealth::default());
        let (shutdown, shutdown_receiver) = watch::channel(false);
        let (stopped_sender, stopped) = watch::channel(false);
        let actor_events = events.clone();
        tokio::spawn(async move {
            run_actor(
                config,
                receiver,
                health_sender,
                actor_events,
                shutdown_receiver,
            )
            .await;
            let _ = stopped_sender.send(true);
        });
        Self {
            sender,
            health,
            events,
            shutdown,
            stopped,
        }
    }

    pub fn enqueue(
        &self,
        operation: InstrumentOperation,
    ) -> Result<EnqueuedOperation, ServerError> {
        let (started_sender, started) = oneshot::channel();
        let (response, receiver) = oneshot::channel();
        self.sender
            .try_send(Job {
                operation,
                started: Some(started_sender),
                response,
                attempt: 0,
            })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => ServerError::queue_full(),
                mpsc::error::TrySendError::Closed(_) => {
                    ServerError::unavailable("instrument service is shutting down")
                }
            })?;
        Ok(EnqueuedOperation {
            started,
            response: receiver,
        })
    }

    pub(crate) async fn execute(
        &self,
        operation: InstrumentOperation,
    ) -> Result<InstrumentResult, ServerError> {
        self.enqueue(operation)?.response.await.map_err(|_| {
            ServerError::unavailable("instrument actor dropped the operation").outcome("unknown")
        })?
    }

    pub(crate) fn health(&self) -> ServiceHealth {
        self.health.borrow().clone()
    }

    pub fn queue_depth(&self) -> usize {
        self.sender.max_capacity() - self.sender.capacity()
    }

    /// Signal event streams and the actor without waiting for SCPI cleanup.
    pub fn begin_shutdown(&self) {
        self.events.begin_shutdown();
        let _ = self.shutdown.send(true);
    }

    pub async fn shutdown(&self) {
        self.begin_shutdown();
        let mut stopped = self.stopped.clone();
        while !*stopped.borrow() {
            if stopped.changed().await.is_err() {
                break;
            }
        }
    }
}

#[derive(Debug)]
struct ExecutionFailure {
    error: Box<ServerError>,
    reconnect: bool,
}

/// Run state attached to each event before it enters replay history.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
struct InstrumentEventContext {
    run_name: Option<String>,
    zone_targets_c: Vec<f64>,
    stage: Option<i64>,
    cycle: Option<i64>,
    step: Option<i64>,
}

impl InstrumentEventContext {
    fn from_status(status: Option<&InstrumentStatusDto>) -> Self {
        let Some(status) = status else {
            return Self::default();
        };
        let zone_targets_c = (1..=status.zone_count)
            .map(|zone| {
                let expected = format!("Zone{zone}");
                status
                    .target_temperatures_c
                    .get(&expected)
                    .copied()
                    .or_else(|| {
                        status
                            .target_temperatures_c
                            .iter()
                            .find(|(name, _)| name.eq_ignore_ascii_case(&expected))
                            .map(|(_, target)| *target)
                    })
                    .unwrap_or_default()
            })
            .collect();
        Self {
            run_name: (status.run.name != "-" && !status.run.name.is_empty())
                .then(|| status.run.name.clone()),
            zone_targets_c,
            stage: nonnegative(status.run.stage),
            cycle: nonnegative(status.run.cycle),
            step: nonnegative(status.run.step),
        }
    }

    /// Update context and report whether this is a terminal run event.
    fn observe(&mut self, topic: &str, message: &str) -> bool {
        if !topic.eq_ignore_ascii_case("Run") {
            return false;
        }

        let mut parts = message.trim().splitn(2, char::is_whitespace);
        let action = parts.next().unwrap_or_default();
        let content = parts
            .next()
            .and_then(|rest| OkResponse::try_from(rest.trim()).ok());

        if action.eq_ignore_ascii_case("Starting") {
            self.run_name = content
                .as_ref()
                .and_then(|content| content.args.first())
                .and_then(scpi_string)
                .filter(|name| name != "-" && !name.is_empty());
            self.stage = None;
            self.cycle = None;
            self.step = None;
        } else if let Some(run_name) = content
            .as_ref()
            .and_then(|content| content.options.get("run"))
            .and_then(scpi_string)
            .filter(|name| name != "-" && !name.is_empty())
        {
            // Collected carries a run name even if Starting was not retained.
            self.run_name = Some(run_name);
        }

        if action.eq_ignore_ascii_case("Stage") {
            let observed_stage = content
                .as_ref()
                .and_then(|content| content.args.first())
                .and_then(scpi_string)
                .and_then(|stage| parse_stage(&stage));
            // POSTRun has no numeric position; retain the final stage.
            if observed_stage.is_some()
                || !content.as_ref().is_some_and(|content| {
                    content.args.first().is_some_and(|stage| {
                        scpi_string(stage)
                            .is_some_and(|stage| stage.eq_ignore_ascii_case("POSTRun"))
                    })
                })
            {
                self.stage = observed_stage;
            }
            self.cycle = None;
            self.step = None;
        } else if action.eq_ignore_ascii_case("Cycle") {
            self.cycle = content
                .as_ref()
                .and_then(|content| content.args.first())
                .and_then(scpi_i64);
            self.step = None;
        } else if action.eq_ignore_ascii_case("Step") {
            self.step = content
                .as_ref()
                .and_then(|content| content.args.first())
                .and_then(scpi_i64);
        } else if action.eq_ignore_ascii_case("Collected") {
            if let Some(content) = content.as_ref() {
                self.stage = content.options.get("stage").and_then(scpi_i64);
                self.cycle = content.options.get("cycle").and_then(scpi_i64);
                self.step = content.options.get("step").and_then(scpi_i64);
            }
        } else if action.eq_ignore_ascii_case("Ramping") {
            self.observe_ramping(content.as_ref());
        }

        ["Ended", "Aborted", "Stopped"]
            .iter()
            .any(|terminal| action.eq_ignore_ascii_case(terminal))
    }

    fn observe_ramping(&mut self, content: Option<&OkResponse>) {
        let Some(content) = content else { return };
        let Some(zones) = content.options.get("zones").map(ToString::to_string) else {
            return;
        };
        let Some(targets) = content.options.get("targets").map(ToString::to_string) else {
            return;
        };
        for (zone, target) in zones.split(',').zip(targets.split(',')) {
            let zone = zone.trim();
            if zone.eq_ignore_ascii_case("Cover") {
                continue;
            }
            let zone = zone
                .get(..4)
                .filter(|prefix| prefix.eq_ignore_ascii_case("Zone"))
                .map_or(zone, |_| &zone[4..]);
            let Ok(zone) = zone.parse::<usize>() else {
                continue;
            };
            let Ok(target) = target.trim().parse::<f64>() else {
                continue;
            };
            // Bound allocation while allowing instruments with more than six zones.
            if zone == 0 || zone > 96 || !target.is_finite() {
                continue;
            }
            if self.zone_targets_c.len() < zone {
                self.zone_targets_c.resize(zone, 0.0);
            }
            self.zone_targets_c[zone - 1] = target;
        }
    }

    fn clear_run(&mut self) {
        self.run_name = None;
        self.stage = None;
        self.cycle = None;
        self.step = None;
    }
}

fn nonnegative(value: i64) -> Option<i64> {
    (value >= 0).then_some(value)
}

fn scpi_string(value: &qslib_core::parser::Value) -> Option<String> {
    value.clone().try_into_string().ok()
}

fn scpi_i64(value: &qslib_core::parser::Value) -> Option<i64> {
    value
        .clone()
        .try_into_i64()
        .ok()
        .or_else(|| value.to_string().parse().ok())
}

fn parse_stage(value: &str) -> Option<i64> {
    if value.eq_ignore_ascii_case("PRERUN") {
        return Some(0);
    }
    value.parse().ok().or_else(|| {
        value
            .get(..5)
            .filter(|prefix| prefix.eq_ignore_ascii_case("Stage"))
            .and_then(|_| value[5..].parse().ok())
    })
}

fn publish_instrument_event(
    events: &EventHub,
    context: &mut InstrumentEventContext,
    message: LogMessage,
) {
    let topic = message.topic.clone();
    let terminal = context.observe(&topic, &message.message);
    events.publish(
        topic.to_ascii_lowercase(),
        json!({
            "instrument_timestamp": message.timestamp,
            "message": message.message,
            "context": context,
        }),
    );
    if terminal {
        context.clear_run();
    }
}

impl From<ServerError> for ExecutionFailure {
    fn from(error: ServerError) -> Self {
        Self {
            error: Box::new(error),
            reconnect: false,
        }
    }
}

impl ExecutionFailure {
    fn transport(message: impl Into<String>) -> Self {
        Self {
            // Submission may have completed before the transport failed.
            error: Box::new(ServerError::unavailable(message).outcome("unknown")),
            reconnect: true,
        }
    }
}

async fn run_actor(
    config: ServiceConfig,
    mut jobs: mpsc::Receiver<Job>,
    health_sender: watch::Sender<ServiceHealth>,
    events: EventHub,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut health = ServiceHealth::default();
    let mut backoff = Duration::from_millis(250);
    let mut pending: Option<Job> = None;

    loop {
        if *shutdown.borrow() {
            return;
        }
        let (connection, mut subscriptions) = match connect_and_initialize(&config).await {
            Ok(connection) => connection,
            Err(error) => {
                health.ready = false;
                health.current_access = None;
                let _ = health_sender.send(health.clone());
                warn!("managed SCPI connect failed: {error}");
                tokio::select! {
                    _ = tokio::time::sleep(jitter(backoff, health.reconnect_count)) => {},
                    job = jobs.recv(), if pending.is_none() => {
                        let Some(job) = job else { return };
                        pending = Some(job);
                    }
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() {
                            return;
                        }
                    }
                }
                backoff = (backoff * 2).min(Duration::from_secs(30));
                health.reconnect_count += 1;
                continue;
            }
        };

        backoff = Duration::from_millis(250);
        health.ready = true;
        health.generation += 1;
        publish_access(&mut health, &health_sender, AccessLevel::Observer, false);
        info!(
            generation = health.generation,
            "managed SCPI connection ready"
        );

        let reset_snapshot = fetch_status(&connection).await.ok();
        let mut event_context = InstrumentEventContext::from_status(reset_snapshot.as_ref());
        events.publish(
            "reset",
            json!({
                "generation": health.generation,
                "connected": true,
                "status": reset_snapshot,
                "context": &event_context,
            }),
        );

        let mut reconnect = false;

        while !reconnect {
            let next_job = async {
                if pending.is_some() {
                    pending.take()
                } else {
                    jobs.recv().await
                }
            };
            tokio::select! {
                job = next_job => {
                    let Some(mut job) = job else {
                        shutdown_connection(connection, &mut health, &health_sender).await;
                        return;
                    };
                    // Do not execute work abandoned while it was queued.
                    if job.response.is_closed() {
                        continue;
                    }
                    if let Some(started) = job.started.take() {
                        let _ = started.send(());
                    }
                    let mut subscription_failed = false;
                    let mut drain_subscriptions = true;
                    let mut shutdown_requested = false;
                    let result = {
                        let execution = execute_operation(
                            &connection,
                            &config,
                            &job.operation,
                            &mut health,
                            &health_sender,
                        );
                        tokio::pin!(execution);
                        loop {
                            tokio::select! {
                                biased;
                                changed = shutdown.changed(), if !shutdown_requested => {
                                    if changed.is_err() || *shutdown.borrow() {
                                        shutdown_requested = true;
                                    }
                                }
                                result = &mut execution => break result,
                                subscription = subscriptions.next(), if drain_subscriptions => {
                                    match subscription {
                                        Some(Ok(message)) => {
                                            publish_instrument_event(
                                                &events,
                                                &mut event_context,
                                                message,
                                            );
                                        }
                                        Some(Err(_lagged)) => {
                                            // Reconnect after resolving the active operation.
                                            subscription_failed = true;
                                        }
                                        None => {
                                            subscription_failed = true;
                                            drain_subscriptions = false;
                                        }
                                    }
                                }
                            }
                        }
                    };
                    match result {
                        Ok(value) => {
                            health.last_successful_command = Some(Utc::now());
                            let _ = health_sender.send(health.clone());
                            let _ = job.response.send(Ok(value));
                            reconnect = matches!(job.operation, InstrumentOperation::Restart { .. });
                        }
                        Err(failure) if failure.reconnect && job.operation.read_only() && job.attempt == 0 => {
                            job.attempt = 1;
                            pending = Some(job);
                            reconnect = true;
                        }
                        Err(failure) => {
                            let _ = job.response.send(Err(*failure.error));
                            reconnect = failure.reconnect;
                        }
                    }
                    reconnect |= subscription_failed;
                    if shutdown_requested {
                        shutdown_connection(connection, &mut health, &health_sender).await;
                        return;
                    }
                }
                subscription = subscriptions.next() => {
                    match subscription {
                        Some(Ok(message)) => {
                            publish_instrument_event(
                                &events,
                                &mut event_context,
                                message,
                            );
                        }
                        Some(Err(_lagged)) => {
                            reconnect = true;
                        }
                        None => reconnect = true,
                    }
                }
                _ = tokio::time::sleep(Duration::from_secs(1)) => {
                    if !connection.is_connected().await {
                        reconnect = true;
                    }
                }
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        shutdown_connection(connection, &mut health, &health_sender).await;
                        return;
                    }
                }
            }
        }

        health.ready = false;
        health.current_access = None;
        let _ = health_sender.send(health.clone());
        events.publish(
            "connection",
            json!({"generation": health.generation, "connected": false}),
        );
        connection.close().await;
        health.reconnect_count += 1;
    }
}

async fn connect_and_initialize(
    config: &ServiceConfig,
) -> Result<(QSConnection, BroadcastStream<LogMessage>), String> {
    if config.max_access < AccessLevel::Observer {
        return Err("--max-access must permit Observer".to_string());
    }
    let host = config.target.ip().to_string();
    let connection = tokio::time::timeout(
        CONNECT_DEADLINE,
        QSConnection::connect_tcp(&host, config.target.port()),
    )
    .await
    .map_err(|_| "greeting deadline exceeded".to_string())?
    .map_err(|error| error.to_string())?;

    let access_result = match config.password.as_deref() {
        Some(password) => {
            connection
                .authenticate_and_set_access_level(password, AccessLevel::Observer)
                .await
        }
        None => connection.set_access_level(AccessLevel::Observer).await,
    };
    access_result.map_err(|error| format!("failed to establish Observer access: {error}"))?;
    let access: AccessState = run_command(&connection, AccessStateQuery, QUERY_DEADLINE)
        .await
        .map_err(|failure| failure.error.message)?;
    if access.level != AccessLevel::Observer || access.exclusive || access.stealth {
        connection.close().await;
        return Err(format!(
            "unexpected access tuple after initialization: {access:?}"
        ));
    }

    // Install the local receiver before enabling remote subscriptions.
    let subscriptions = subscription_stream(&connection);
    run_command(
        &connection,
        Subscribe::topics(&["Temperature", "Time", "Run", "Error", "LEDStatus"])
            .with_timestamp(true),
        QUERY_DEADLINE,
    )
    .await
    .map_err(|failure| failure.error.message)?;
    Ok((connection, subscriptions))
}

async fn execute_operation(
    connection: &QSConnection,
    config: &ServiceConfig,
    operation: &InstrumentOperation,
    health: &mut ServiceHealth,
    health_sender: &watch::Sender<ServiceHealth>,
) -> Result<InstrumentResult, ExecutionFailure> {
    let _filesystem_transaction = if operation.reads_or_mutates_filesystem() {
        Some(config.filesystem_transaction.lock().await)
    } else {
        None
    };
    let required = operation.required_access();
    if required > config.max_access {
        return Err(ServerError::forbidden(format!(
            "operation requires {} access, above configured cap {}",
            String::from(required),
            String::from(config.max_access.clone())
        ))
        .into());
    }

    if required > AccessLevel::Observer {
        set_and_verify_access(connection, required.clone(), operation.exclusive()).await?;
        publish_access(
            health,
            health_sender,
            required.clone(),
            operation.exclusive(),
        );
    }

    // Keep the actor serialized through rollback; SCPI waits have deadlines.
    let result: Result<InstrumentResult, ExecutionFailure> = async {
        match operation {
            InstrumentOperation::Status => {
                let status = fetch_status(connection).await?;
                Ok(InstrumentResult::Status(Box::new(status)))
            }
            InstrumentOperation::ErrorLog { limit } => {
                let log = run_command(connection, ErrorLogQuery, QUERY_DEADLINE).await?;
                Ok(InstrumentResult::ErrorLog(ErrorLogDto {
                    errors: log
                        .recent(*limit)
                        .into_iter()
                        .map(ErrorLogEntryDto::from)
                        .collect(),
                }))
            }
            InstrumentOperation::SystemLog(log) => {
                let text = run_command(connection, SystemLogQuery(*log), CONTROL_DEADLINE).await?;
                Ok(InstrumentResult::SystemLog(SystemLogDto {
                    name: log.name().to_string(),
                    text: text.0,
                }))
            }
            InstrumentOperation::RunStatus => {
                let status = run_command(connection, RunStatusQuery, QUERY_DEADLINE).await?;
                let remaining = fetch_remaining_time(connection).await?;
                Ok(InstrumentResult::RunStatus(RunStatusDto::from_parts(
                    status, remaining,
                )))
            }
            InstrumentOperation::RunningProtocol => {
                let status = run_command(connection, RunStatusQuery, QUERY_DEADLINE).await?;
                if status.name == "-" || status.state.eq_ignore_ascii_case("IDLE") {
                    return Err(ServerError::not_found("no protocol is currently running").into());
                }
                let metadata =
                    run_command(connection, RunningProtocolMetadataQuery, QUERY_DEADLINE)
                        .await?;
                let body = run_command(connection, RunningProtocolBodyQuery, QUERY_DEADLINE)
                    .await?
                    .0;
                let scpi = qslib_core::commands::running_protocol_command(
                    &metadata.name,
                    metadata.sample_volume,
                    &metadata.run_mode,
                    &body,
                );
                Ok(InstrumentResult::RunningProtocol(RunningProtocolDto {
                    name: metadata.name,
                    sample_volume: metadata.sample_volume,
                    run_mode: metadata.run_mode,
                    scpi,
                }))
            }
            InstrumentOperation::SetPower(enabled) => {
                run_command(
                    connection,
                    if *enabled {
                        PowerSet::on()
                    } else {
                        PowerSet::off()
                    },
                    operation.deadline(),
                )
                .await?;
                Ok(InstrumentResult::Unit)
            }
            InstrumentOperation::SetBlock { enabled, target_c } => {
                run_command(
                    connection,
                    BlockSet {
                        enabled: *enabled,
                        target_c: *target_c,
                    },
                    operation.deadline(),
                )
                .await?;
                Ok(InstrumentResult::Unit)
            }
            InstrumentOperation::SetIndicator { color, mode } => {
                run_command(
                    connection,
                    StatusLedSet::new(*color, *mode),
                    operation.deadline(),
                )
                .await?;
                Ok(InstrumentResult::Unit)
            }
            InstrumentOperation::IndicatorOff => {
                run_command(connection, StatusLedOff, operation.deadline()).await?;
                Ok(InstrumentResult::Unit)
            }
            InstrumentOperation::Drawer {
                open,
                lower_cover,
                verify,
            } => {
                if *open {
                    run_command(connection, DrawerOpen, operation.deadline()).await?;
                } else {
                    run_command(connection, DrawerClose, operation.deadline()).await?;
                    if *lower_cover {
                        run_command(connection, CoverDown, operation.deadline()).await?;
                    }
                }
                if *verify {
                    let expected = if *open {
                        DrawerStatus::Open
                    } else {
                        DrawerStatus::Closed
                    };
                    let expected_text = format!("{expected:?}");
                    verify_drawer(connection, expected, &expected_text).await?;
                    if !*open && *lower_cover {
                        verify_cover_down(connection).await?;
                    }
                }
                Ok(InstrumentResult::Unit)
            }
            InstrumentOperation::CoverDown {
                verify,
                ensure_drawer,
            } => {
                if *ensure_drawer {
                    let drawer =
                        run_command(connection, DrawerStatusQuery, QUERY_DEADLINE).await?;
                    if matches!(drawer, DrawerStatus::Open | DrawerStatus::Unknown) {
                        run_command(connection, DrawerClose, operation.deadline()).await?;
                    }
                }
                run_command(connection, CoverDown, operation.deadline()).await?;
                if *verify {
                    if *ensure_drawer {
                        verify_drawer(connection, DrawerStatus::Closed, "closed").await?;
                    }
                    verify_cover_down(connection).await?;
                }
                Ok(InstrumentResult::Unit)
            }
            InstrumentOperation::Pause { name } => {
                verify_requested_run(connection, name).await?;
                run_ack_command(connection, PauseRun, operation.deadline()).await?;
                verify_run_state(connection, name, |status| async move {
                    Ok(status.state.eq_ignore_ascii_case("Paused"))
                })
                .await?;
                Ok(InstrumentResult::Unit)
            }
            InstrumentOperation::Resume { name } => {
                verify_requested_run(connection, name).await?;
                run_ack_command(connection, ResumeRun, operation.deadline()).await?;
                verify_run_state(connection, name, |status| async move {
                    Ok(!status.state.eq_ignore_ascii_case("Paused"))
                })
                .await?;
                Ok(InstrumentResult::Unit)
            }
            InstrumentOperation::Stop { name } => {
                let actual = verify_requested_run(connection, name).await?;
                run_ack_command(connection, StopRun(actual), operation.deadline()).await?;
                verify_run_state(connection, name, |status| async move {
                    Ok(run_ended(&status)
                        || run_command(connection, StopRequestedQuery, QUERY_DEADLINE)
                            .await?
                            .0)
                })
                .await?;
                Ok(InstrumentResult::Unit)
            }
            InstrumentOperation::Abort { name } => {
                let actual = verify_requested_run(connection, name).await?;
                let aborted = run_command(connection, AbortRun(actual), operation.deadline()).await;
                let stopped = |status: RunStatus| async move { Ok(run_ended(&status)) };
                match aborted {
                    Ok(()) => {
                        verify_run_state(connection, name, stopped)
                            .await?;
                    }
                    Err(failure) if abort_failed_after_run_aborted(&failure.error.message) => {
                        if verify_run_state(connection, name, stopped)
                            .await
                            .is_err()
                        {
                            return Err(failure);
                        }
                        warn!(error = %failure.error.message, "AbortRun failed after the run stopped; finishing its cleanup");
                        connection
                            .finish_abort_cleanup()
                            .await
                            .map_err(command_error_failure)?;
                    }
                    Err(failure) => return Err(failure),
                }
                Ok(InstrumentResult::Unit)
            }
            InstrumentOperation::StartRun(input) => {
                start_run(connection, input, operation.deadline()).await?;
                Ok(InstrumentResult::Unit)
            }
            InstrumentOperation::PreflightRun(input) => {
                preflight_run(connection, input).await?;
                Ok(InstrumentResult::Unit)
            }
            InstrumentOperation::Compile {
                name,
                experiments_root,
                completed_root,
            } => {
                let compile_name = name.clone();
                let experiments_root = experiments_root.clone();
                let completed_root = completed_root.clone();
                let compile_files = filesystem_task("EDS compile preparation", move || {
                    prepare_compile_filesystem(
                        &compile_name,
                        &experiments_root,
                        &completed_root,
                    )
                })
                .await??;
                let generated = compile_files.generated.clone();
                let generated_backup = compile_files.generated_backup.clone();

                let mut possibly_accepted = false;
                let compile_result: Result<(), ExecutionFailure> = async {
                    possibly_accepted = true;
                    let mut receiver =
                        send(connection, ExperimentCompile { name: name.clone() }).await?;
                    let pending = match acknowledgement(&mut receiver, CONTROL_DEADLINE).await {
                        Ok(pending) => pending,
                        Err(CommandFailure::Rejected(failure)) => {
                            possibly_accepted = false;
                            return Err(failure);
                        }
                        Err(CommandFailure::Unknown(failure)) => return Err(failure),
                    };

                    // The asynchronous command no longer needs Controller access,
                    // but its terminal response still determines completion.
                    set_and_verify_access(connection, AccessLevel::Observer, false).await?;
                    publish_access(health, health_sender, AccessLevel::Observer, false);

                    if pending {
                        match receiver
                            .receive_response_with_timeout(operation.deadline())
                            .await
                        {
                            Err(ReceiveOkResponseError::Timeout) => {
                                return Err(ExecutionFailure::transport(
                                    "EDS compilation deadline exceeded",
                                ));
                            }
                            Err(ReceiveOkResponseError::ConnectionClosed) => {
                                return Err(ExecutionFailure::transport(
                                    "SCPI connection closed during EDS compilation",
                                ));
                            }
                            Ok(Err(error)) => {
                                return Err(ServerError::instrument_rejection(error.to_string()).into());
                            }
                            Ok(Ok(())) => {}
                            Err(error) => {
                                return Err(ExecutionFailure::transport(format!(
                                    "invalid EDS compilation response: {error}"
                                )));
                            }
                        }
                    }
                    let archive = generated.clone();
                    let archive_exists =
                        filesystem_task("EDS compile output check", move || archive.is_file())
                            .await?;
                    if !archive_exists {
                        return Err(ServerError::internal(
                            "EDS compilation completed without producing an archive",
                        )
                        .outcome("unknown")
                        .into());
                    }

                    set_and_verify_access(connection, AccessLevel::Controller, false).await?;
                    publish_access(health, health_sender, AccessLevel::Controller, false);
                    run_command(
                        connection,
                        FileMove {
                            source: format!("experiments:{name}.eds"),
                            destination: format!("public_run_complete:{name}.eds"),
                        },
                        CONTROL_DEADLINE,
                    )
                    .await?;
                    run_command(
                        connection,
                        ExperimentCollected { name: name.clone() },
                        CONTROL_DEADLINE,
                    )
                    .await?;
                    Ok(())
                }
                .await;

                match compile_result {
                    Ok(()) => {
                        let cleanup_files = compile_files.clone();
                        filesystem_task("EDS compile cleanup", move || {
                            finish_compile_filesystem(&cleanup_files)
                        })
                        .await??;
                        Ok(InstrumentResult::Unit)
                    }
                    Err(mut failure) if possibly_accepted => {
                        failure.error.outcome = "unknown";
                        add_preserved_paths(
                            &mut failure.error,
                            "EDS compilation may have been accepted; the preexisting artifact remains quarantined",
                            [&generated_backup],
                        );
                        Err(failure)
                    }
                    Err(failure) => {
                        let rollback_files = compile_files.clone();
                        let failure = filesystem_task("EDS compile rollback", move || {
                            rollback_compile_filesystem(&rollback_files, failure)
                        })
                        .await?;
                        Err(failure)
                    }
                }
            }
            InstrumentOperation::DeleteExperiment {
                name,
                experiments_root,
            } => {
                let status = run_command(connection, RunStatusQuery, QUERY_DEADLINE).await?;
                if status.name == *name && !status.state.eq_ignore_ascii_case("IDLE") {
                    return Err(ServerError::conflict("cannot delete the current run").into());
                }
                let name = name.clone();
                let experiments_root = experiments_root.clone();
                filesystem_task("experiment deletion", move || {
                    delete_experiment_filesystem(&experiments_root, &name)
                })
                .await??;
                Ok(InstrumentResult::Unit)
            }
            InstrumentOperation::ReplaceProtocol {
                name,
                root,
                protocol,
                tcprotocol_xml,
                qsl_tcprotocol_xml,
            } => {
                let protocol_root = root.clone();
                let root_exists =
                    filesystem_task("protocol path check", move || protocol_root.is_dir()).await?;
                if !root_exists {
                    return Err(ServerError::new(
                        StatusCode::NOT_FOUND,
                        "run_not_found",
                        "working run not found",
                    )
                    .details(json!({"name": name}))
                    .into());
                }
                let status = run_command(connection, RunStatusQuery, QUERY_DEADLINE).await?;
                if status.name != *name || status.state.eq_ignore_ascii_case("IDLE") {
                    let current_name = status.name.clone();
                    return Err(ServerError::new(
                        StatusCode::CONFLICT,
                        "not_running",
                        format!("current run is {:?}, not {:?}", current_name, name),
                    )
                    .details(json!({
                        "requested": name,
                        "current": RunStatusDto::from(status),
                    }))
                    .into());
                }
                let protocol_root = root.clone();
                let tcprotocol_xml = Arc::clone(tcprotocol_xml);
                let qsl_tcprotocol_xml = Arc::clone(qsl_tcprotocol_xml);
                let files = filesystem_task("protocol staging", move || {
                    crate::package::PreparedProtocolFiles::prepare(
                        &protocol_root,
                        &tcprotocol_xml,
                        &qsl_tcprotocol_xml,
                    )
                })
                .await??;
                if let Err(failure) =
                    run_command(connection, protocol.clone(), operation.deadline()).await
                {
                    let _ =
                        filesystem_task("protocol staging cleanup", move || drop(files)).await;
                    return Err(failure);
                }
                filesystem_task("protocol installation", move || files.install_after_live())
                    .await??;
                Ok(InstrumentResult::Unit)
            }
            InstrumentOperation::Restart { force } => {
                if !*force {
                    let status = run_command(connection, RunStatusQuery, QUERY_DEADLINE).await?;
                    if !run_ended(&status) {
                        return Err(ServerError::new(
                            StatusCode::CONFLICT,
                            "machine_busy",
                            format!(
                                "cannot restart while run {:?} is active; set force to restart anyway",
                                status.name
                            ),
                        )
                        .details(json!({"current": RunStatusDto::from(status)}))
                        .into());
                    }
                }
                connection
                    .restart_system(Some(operation.deadline()))
                    .await
                    .map_err(command_error_failure)?;
                Ok(InstrumentResult::Unit)
            }
        }
    }
    .await;

    // A successful restart discards this session. The actor will connect as Observer.
    if matches!(operation, InstrumentOperation::Restart { .. }) && result.is_ok() {
        return result;
    }
    if required > AccessLevel::Observer {
        if let Err(failure) = set_and_verify_access(connection, AccessLevel::Observer, false).await
        {
            if let Err(mut operation_failure) = result {
                operation_failure.error.outcome = "unknown";
                operation_failure.error.retryable = true;
                add_access_restoration_error(&mut operation_failure.error, &failure.error.message);
                operation_failure.reconnect = true;
                return Err(operation_failure);
            }
            return Err(ExecutionFailure {
                error: Box::new(
                    ServerError::unavailable(format!(
                        "operation finished but Observer access restoration failed: {}",
                        failure.error.message
                    ))
                    .outcome("unknown"),
                ),
                reconnect: true,
            });
        }
        publish_access(health, health_sender, AccessLevel::Observer, false);
    }
    result
}

async fn filesystem_task<T>(
    context: &'static str,
    task: impl FnOnce() -> T + Send + 'static,
) -> Result<T, ExecutionFailure>
where
    T: Send + 'static,
{
    tokio::task::spawn_blocking(task).await.map_err(|error| {
        ExecutionFailure::from(
            ServerError::internal(format!("{context} task failed: {error}")).outcome("unknown"),
        )
    })
}

#[derive(Debug, Clone)]
struct CompileFilesystem {
    generated: std::path::PathBuf,
    generated_backup: std::path::PathBuf,
}

fn prepare_compile_filesystem(
    name: &str,
    experiments_root: &std::path::Path,
    completed_root: &std::path::Path,
) -> Result<CompileFilesystem, ExecutionFailure> {
    let working = experiments_root.join(name);
    if !working.is_dir() {
        return Err(ServerError::new(
            StatusCode::NOT_FOUND,
            "run_not_found",
            "working run not found",
        )
        .details(json!({"name": name}))
        .into());
    }
    let attributes = crate::file::read_attributes(&working)?;
    if !attributes.contains_key("run") {
        return Err(ServerError::new(
            StatusCode::NOT_FOUND,
            "run_not_found",
            "working directory is not marked as a run",
        )
        .details(json!({"name": name, "attributes": attributes}))
        .into());
    }
    let finished = attributes
        .get("state")
        .and_then(Value::as_str)
        .is_some_and(|state| {
            state.eq_ignore_ascii_case("Completed") || state.eq_ignore_ascii_case("Terminated")
        });
    if !finished {
        return Err(ServerError::new(
            StatusCode::CONFLICT,
            "run_not_finished",
            "run state is not Completed or Terminated",
        )
        .details(json!({"name": name, "attributes": attributes}))
        .into());
    }
    if attribute_is_true(&attributes, "collected") {
        return Err(ServerError::new(
            StatusCode::CONFLICT,
            "already_collected",
            "run has already been collected",
        )
        .details(json!({"name": name, "attributes": attributes}))
        .into());
    }

    let generated = experiments_root.join(format!("{name}.eds"));
    let completed = completed_root.join(format!("{name}.eds"));
    if completed.exists() {
        return Err(ServerError::new(
            StatusCode::CONFLICT,
            "completed_exists",
            "completed EDS already exists",
        )
        .details(json!({"name": name}))
        .into());
    }
    let generated_backup = experiments_root.join(format!(
        ".{name}.{}.eds.qslib-compile-backup",
        uuid::Uuid::new_v4()
    ));
    if path_present(&generated).map_err(|error| {
        ServerError::internal(format!(
            "failed to inspect generated EDS before compilation: {error}"
        ))
    })? {
        std::fs::rename(&generated, &generated_backup).map_err(|error| {
            ServerError::internal(format!(
                "failed to quarantine preexisting generated EDS: {error}"
            ))
        })?;
    }

    Ok(CompileFilesystem {
        generated,
        generated_backup,
    })
}

fn finish_compile_filesystem(files: &CompileFilesystem) -> Result<(), ExecutionFailure> {
    match remove_path_raw(&files.generated_backup) {
        Ok(()) => Ok(()),
        Err(error) => Err(filesystem_failure(
            "EDS compilation succeeded but stale-artifact cleanup was incomplete",
            vec![format!(
                "failed to remove quarantined generated EDS: {error}"
            )],
            [&files.generated_backup],
            None,
        )),
    }
}

fn rollback_compile_filesystem(
    files: &CompileFilesystem,
    failure: ExecutionFailure,
) -> ExecutionFailure {
    if !path_present(&files.generated_backup).unwrap_or(true) {
        return failure;
    }
    if path_present(&files.generated).unwrap_or(true) {
        return filesystem_failure(
            "EDS compilation was rejected but the output path changed before rollback",
            vec!["refusing to overwrite the unexpected generated EDS".to_string()],
            [&files.generated_backup, &files.generated],
            Some(failure),
        );
    }
    match restore_path_checked(&files.generated_backup, &files.generated) {
        Ok(()) => failure,
        Err(error) => filesystem_failure(
            "EDS compilation was rejected and stale-artifact restoration was incomplete",
            vec![error],
            [&files.generated_backup, &files.generated],
            Some(failure),
        ),
    }
}

fn delete_experiment_filesystem(
    experiments_root: &std::path::Path,
    name: &str,
) -> Result<(), ExecutionFailure> {
    let working = experiments_root.join(name);
    let staged = experiments_root
        .join(crate::package::STAGING_DIR)
        .join(name);
    if !working.exists() && !staged.exists() {
        return Err(ServerError::not_found("experiment not found").into());
    }
    remove_path_checked(&working)?;
    remove_path_checked(&staged)
}

async fn start_run(
    connection: &QSConnection,
    input: &StartRunInput,
    deadline: Duration,
) -> Result<(), ExecutionFailure> {
    preflight_run(
        connection,
        &PreflightRunInput {
            experiment: input.experiment.clone(),
            overwrite: input.overwrite,
            experiments_root: input.experiments_root.clone(),
            completed_root: input.completed_root.clone(),
        },
    )
    .await?;

    let working = input.experiments_root.join(&input.experiment);
    let completed = input
        .completed_root
        .join(format!("{}.eds", input.experiment));

    let suffix = uuid::Uuid::new_v4();
    let working_backup = input
        .experiments_root
        .join(format!(".{}.{}.qslib-backup", input.experiment, suffix));
    let completed_backup = input
        .completed_root
        .join(format!(".{}.{}.eds.qslib-backup", input.experiment, suffix));
    let paths = StartRunFiles {
        working: working.clone(),
        completed: completed.clone(),
        working_backup: working_backup.clone(),
        completed_backup: completed_backup.clone(),
    };
    let backup_paths = paths.clone();
    filesystem_task("run-start backup", move || backup_paths.prepare()).await??;

    let mut phase = StartRunPhase::Preparing;
    let result: Result<(), ExecutionFailure> = async {
        run_command(connection, PowerSet::on(), deadline).await?;
        run_command(connection, DrawerClose, deadline).await?;
        run_command(connection, CoverDown, deadline).await?;
        if input.require_drawer_check {
            let drawer = run_command(connection, DrawerStatusQuery, QUERY_DEADLINE).await?;
            let cover = run_command(connection, CoverPositionQuery, QUERY_DEADLINE).await?;
            if drawer != DrawerStatus::Closed || cover != CoverPosition::Down {
                return Err(ServerError::conflict(format!(
                    "drawer/cover verification failed ({drawer:?}, {cover:?})"
                ))
                .into());
            }
        }
        tracking_phase(
            &mut phase,
            StartRunPhase::ExperimentNewSubmitted,
            StartRunPhase::ExperimentCreated,
            StartRunPhase::Preparing,
            submit(
                connection,
                ExperimentNew {
                    name: input.experiment.clone(),
                    template: "ruo".to_string(),
                },
                deadline,
            ),
        )
        .await?;
        let merge_paths = paths.clone();
        let staged = input.staged.staged_root().to_path_buf();
        filesystem_task("staged experiment merge", move || {
            merge_paths.merge(&staged)
        })
        .await??;
        let protocol = ProtocolDefinition::new(input.protocol_scpi.clone()).map_err(|error| {
            ServerError::bad_request(format!("invalid staged QSLib protocol: {error}"))
        })?;
        wait_for_run_cleanup(connection).await?;
        tracking_phase(
            &mut phase,
            StartRunPhase::ProtocolSubmitted,
            StartRunPhase::ProtocolDefined,
            StartRunPhase::ExperimentCreated,
            submit(connection, protocol, deadline),
        )
        .await?;
        tracking_phase(
            &mut phase,
            StartRunPhase::RunStartSubmitted,
            StartRunPhase::RunStartSubmitted,
            StartRunPhase::ProtocolDefined,
            submit_ack(
                connection,
                RunStart {
                    sample_volume: input.sample_volume,
                    run_mode: input.run_mode.clone(),
                    protocol: input.protocol_name.clone(),
                    experiment: input.experiment.clone(),
                },
                deadline,
            ),
        )
        .await?;
        let verification_deadline = Instant::now() + deadline;
        loop {
            let status = run_command(connection, RunStatusQuery, QUERY_DEADLINE).await?;
            if status.name == input.experiment && !status.state.eq_ignore_ascii_case("IDLE") {
                phase = StartRunPhase::Running;
                break;
            }
            if Instant::now() >= verification_deadline {
                return Err(ServerError::timeout(format!(
                    "run start was accepted but current run did not become {:?}",
                    input.experiment
                ))
                .outcome("unknown")
                .into());
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        Ok(())
    }
    .await;

    match result {
        Ok(()) => {
            let cleanup_paths = paths.clone();
            filesystem_task("run-start backup cleanup", move || cleanup_paths.finish())
                .await?
                .map_err(ExecutionFailure::from)
        }
        Err(mut failure) => {
            if let Some((note, phase_name, command)) = phase.unknown_submission() {
                failure.error.outcome = "unknown";
                let accepted_snapshot = input.staged.retain();
                add_start_reconciliation_details(
                    &mut failure.error,
                    note,
                    phase_name,
                    command,
                    &paths,
                    accepted_snapshot,
                );
                return Err(failure);
            }
            let rollback_paths = paths.clone();
            let rollback_errors =
                filesystem_task("run-start rollback", move || rollback_paths.rollback()).await?;
            if rollback_errors.is_empty() {
                Err(failure)
            } else {
                Err(filesystem_failure(
                    "run start failed and filesystem rollback was incomplete",
                    rollback_errors,
                    [
                        paths.working_backup.as_path(),
                        paths.completed_backup.as_path(),
                    ],
                    Some(failure),
                ))
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StartRunPhase {
    Preparing,
    ExperimentNewSubmitted,
    ExperimentCreated,
    ProtocolSubmitted,
    ProtocolDefined,
    RunStartSubmitted,
    Running,
}

impl StartRunPhase {
    /// For a phase in which a command was sent but its result is unknown: a
    /// note for the error, the phase name and the command.
    fn unknown_submission(self) -> Option<(&'static str, &'static str, &'static str)> {
        match self {
            Self::ExperimentNewSubmitted => Some((
                "EXP:NEW was submitted but its result is unknown; filesystem rollback was not attempted",
                "experiment_new",
                "EXP:NEW",
            )),
            Self::ProtocolSubmitted => Some((
                "protocol definition was submitted but its result is unknown; filesystem rollback was not attempted",
                "protocol_definition",
                "PROTOCOL",
            )),
            Self::RunStartSubmitted => Some((
                "run start may have been accepted; filesystem rollback was not attempted",
                "run_start",
                "RP",
            )),
            _ => None,
        }
    }
}

async fn preflight_run(
    connection: &QSConnection,
    input: &PreflightRunInput,
) -> Result<(), ExecutionFailure> {
    let status = run_command(connection, RunStatusQuery, QUERY_DEADLINE).await?;
    if status.state.eq_ignore_ascii_case("ERROR") {
        let errors = fetch_recent_fatal_errors(connection)
            .await
            .unwrap_or_default();
        return Err(ServerError::new(
            StatusCode::CONFLICT,
            "machine_error",
            "instrument is in the Error state, which restarting its InstrumentServer clears",
        )
        .details(json!({"current": RunStatusDto::from(status), "errors": errors}))
        .into());
    }
    if !status.state.eq_ignore_ascii_case("IDLE") {
        return Err(ServerError::new(
            StatusCode::CONFLICT,
            "machine_busy",
            format!("instrument is not idle (state {})", status.state),
        )
        .details(json!({"current": RunStatusDto::from(status)}))
        .into());
    }

    let filesystem_input = input.clone();
    filesystem_task("run preflight", move || {
        preflight_filesystem(&filesystem_input)
    })
    .await?
}

fn attribute_is_true(attributes: &std::collections::BTreeMap<String, Value>, key: &str) -> bool {
    attributes.get(key).is_some_and(|value| match value {
        Value::Bool(value) => *value,
        Value::String(value) => value.eq_ignore_ascii_case("true"),
        _ => false,
    })
}

fn preflight_filesystem(input: &PreflightRunInput) -> Result<(), ExecutionFailure> {
    let working = input.experiments_root.join(&input.experiment);
    if working.exists() && input.overwrite == OverwriteMode::False {
        return Err(ServerError::new(
            StatusCode::CONFLICT,
            "working_exists",
            "working experiment already exists",
        )
        .details(json!({"name": input.experiment}))
        .into());
    }
    if working.is_dir() && input.overwrite == OverwriteMode::Incomplete {
        let attributes = crate::file::read_attributes(&working)?;
        let completed = attributes
            .get("state")
            .and_then(Value::as_str)
            .is_some_and(|state| state.eq_ignore_ascii_case("Completed"));
        if completed && !attribute_is_true(&attributes, "collected") {
            return Err(ServerError::new(
                StatusCode::CONFLICT,
                "uncollected_exists",
                "working experiment completed but has not been collected",
            )
            .details(json!({"name": input.experiment, "attributes": attributes}))
            .into());
        }
    }
    if input
        .completed_root
        .join(format!("{}.eds", input.experiment))
        .exists()
        && input.overwrite != OverwriteMode::True
    {
        return Err(ServerError::new(
            StatusCode::CONFLICT,
            "completed_exists",
            "completed run already exists",
        )
        .details(json!({"name": input.experiment}))
        .into());
    }
    Ok(())
}

fn filesystem_failure<P>(
    message: &str,
    recovery_errors: Vec<String>,
    possible_backups: impl IntoIterator<Item = P>,
    cause: Option<ExecutionFailure>,
) -> ExecutionFailure
where
    P: AsRef<std::path::Path>,
{
    ExecutionFailure {
        error: Box::new(crate::start_files::recovery_failure(
            message,
            recovery_errors,
            possible_backups,
            cause.as_ref().map(|failure| failure.error.as_ref()),
        )),
        reconnect: cause.is_some_and(|failure| failure.reconnect),
    }
}

fn add_preserved_paths<P>(error: &mut ServerError, note: &str, paths: impl IntoIterator<Item = P>)
where
    P: AsRef<std::path::Path>,
{
    let previous = error.details.take();
    error.details = Some(json!({
        "note": note,
        "preserved_paths": existing_paths(paths),
        "cause_details": previous,
    }));
}

fn add_start_reconciliation_details(
    error: &mut ServerError,
    note: &str,
    phase: &str,
    command: &str,
    paths: &StartRunFiles,
    accepted_snapshot: &std::path::Path,
) {
    let previous = error.details.take();
    error.details = Some(json!({
        "note": note,
        "phase": phase,
        "command": command,
        "filesystem_rollback_attempted": false,
        "filesystem_paths": {
            "working": paths.working.display().to_string(),
            "completed": paths.completed.display().to_string(),
            "working_backup": paths.working_backup.display().to_string(),
            "completed_backup": paths.completed_backup.display().to_string(),
            "accepted_package_snapshot": accepted_snapshot.display().to_string(),
        },
        "preserved_paths": existing_paths([
            paths.working.as_path(),
            paths.completed.as_path(),
            paths.working_backup.as_path(),
            paths.completed_backup.as_path(),
            accepted_snapshot,
        ]),
        "cause_details": previous,
    }));
}

fn add_access_restoration_error(error: &mut ServerError, message: &str) {
    match error.details.take() {
        Some(Value::Object(mut details)) => {
            details.insert(
                "access_restoration_error".to_string(),
                Value::String(message.to_string()),
            );
            error.details = Some(Value::Object(details));
        }
        previous => {
            error.details = Some(json!({
                "access_restoration_error": message,
                "cause_details": previous,
            }));
        }
    }
}

fn remove_path_checked(path: &std::path::Path) -> Result<(), ExecutionFailure> {
    remove_path_raw(path).map_err(|error| {
        ExecutionFailure::from(
            ServerError::internal(format!("failed to delete experiment resource: {error}"))
                .outcome("unknown"),
        )
    })
}

fn subscription_stream(connection: &QSConnection) -> BroadcastStream<LogMessage> {
    if !connection.logchannels.contains_key("*") {
        let (sender, _) = tokio::sync::broadcast::channel(INSTRUMENT_EVENT_BUFFER);
        connection.logchannels.insert("*".to_string(), sender);
    }
    BroadcastStream::new(
        connection
            .logchannels
            .get("*")
            .expect("wildcard log channel was just installed")
            .subscribe(),
    )
}

async fn fetch_status(connection: &QSConnection) -> Result<InstrumentStatusDto, ExecutionFailure> {
    let machine = run_command(connection, MachineStatusQuery, QUERY_DEADLINE).await?;
    let power = run_command(connection, PowerQuery, QUERY_DEADLINE).await?;
    let block = run_command(connection, BlockQuery, QUERY_DEADLINE).await?;
    let zones = run_command(connection, ControlZonesQuery, QUERY_DEADLINE).await?;
    let indicator = run_command(connection, StatusLedQuery, QUERY_DEADLINE).await?;
    let run = run_command(connection, RunStatusQuery, QUERY_DEADLINE).await?;
    let remaining_time = fetch_remaining_time(connection).await?;
    let error_count = fetch_error_count(connection).await?;
    let fatal_errors = if run.state.eq_ignore_ascii_case("ERROR") {
        fetch_recent_fatal_errors(connection).await?
    } else {
        Vec::new()
    };
    let mut status = InstrumentStatusDto::from_parts(
        machine,
        power,
        block,
        zones,
        indicator,
        run,
        remaining_time,
    );
    status.error_count = error_count;
    status.fatal_errors = fatal_errors;
    Ok(status)
}

/// Treat unsupported remaining-time queries as no estimate; transport and
/// malformed-response failures still invalidate the connection.
async fn fetch_remaining_time(connection: &QSConnection) -> Result<Option<i64>, ExecutionFailure> {
    match run_command(connection, RemainingTimeQuery, QUERY_DEADLINE).await {
        Ok(remaining) => Ok(remaining.0),
        Err(failure) if !failure.reconnect => {
            debug!(
                error = %failure.error.message,
                "instrument does not provide a remaining-time estimate"
            );
            Ok(None)
        }
        Err(failure) => Err(failure),
    }
}

/// Read the most recent Fatal error log entries, giving none if the
/// instrument refuses the query; transport failures still invalidate the
/// connection.
async fn fetch_recent_fatal_errors(
    connection: &QSConnection,
) -> Result<Vec<ErrorLogEntryDto>, ExecutionFailure> {
    match run_command(connection, ErrorLogQuery, QUERY_DEADLINE).await {
        Ok(log) => Ok(log
            .recent_fatal(STATUS_FATAL_ERRORS)
            .into_iter()
            .map(ErrorLogEntryDto::from)
            .collect()),
        Err(failure) if !failure.reconnect => {
            warn!(
                error = %failure.error.message,
                "could not read the instrument error log"
            );
            Ok(Vec::new())
        }
        Err(failure) => Err(failure),
    }
}

/// Read `ERRor?`, giving `None` if the instrument refuses the query.
async fn fetch_error_count(connection: &QSConnection) -> Result<Option<usize>, ExecutionFailure> {
    match run_command(connection, ErrorCountQuery, QUERY_DEADLINE).await {
        Ok(count) => Ok(Some(count)),
        Err(failure) if !failure.reconnect => {
            debug!(
                error = %failure.error.message,
                "instrument does not provide an error count"
            );
            Ok(None)
        }
        Err(failure) => Err(failure),
    }
}

async fn set_and_verify_access(
    connection: &QSConnection,
    level: AccessLevel,
    exclusive: bool,
) -> Result<(), ExecutionFailure> {
    run_command(
        connection,
        AccessLevelSet::new(level.clone())
            .with_exclusive(exclusive)
            .with_stealth(false),
        CONTROL_DEADLINE,
    )
    .await?;
    let actual: AccessState = run_command(connection, AccessStateQuery, QUERY_DEADLINE).await?;
    if actual.level != level || actual.exclusive != exclusive || actual.stealth {
        return Err(ExecutionFailure::transport(format!(
            "access verification failed: requested ({level:?}, {exclusive}, false), got {actual:?}"
        )));
    }
    Ok(())
}

/// Check the drawer position; `expected_text` names `expected` in the error.
async fn verify_drawer(
    connection: &QSConnection,
    expected: DrawerStatus,
    expected_text: &str,
) -> Result<(), ExecutionFailure> {
    let drawer = run_command(connection, DrawerStatusQuery, QUERY_DEADLINE).await?;
    if drawer != expected {
        return Err(ServerError::conflict(format!(
            "drawer verification failed: expected {expected_text}, got {drawer:?}"
        ))
        .into());
    }
    Ok(())
}

async fn verify_cover_down(connection: &QSConnection) -> Result<(), ExecutionFailure> {
    let cover = run_command(connection, CoverPositionQuery, QUERY_DEADLINE).await?;
    if cover != CoverPosition::Down {
        return Err(ServerError::conflict(format!(
            "cover verification failed: expected down, got {cover:?}"
        ))
        .into());
    }
    Ok(())
}

async fn verify_requested_run(
    connection: &QSConnection,
    requested: &str,
) -> Result<String, ExecutionFailure> {
    let status = run_command(connection, RunStatusQuery, QUERY_DEADLINE).await?;
    if status.state.eq_ignore_ascii_case("IDLE") || status.name == "-" {
        return Err(ServerError::new(
            StatusCode::CONFLICT,
            "not_running",
            "there is no current run",
        )
        .details(json!({"current": RunStatusDto::from(status)}))
        .into());
    }
    if status.name != requested {
        let current_name = status.name.clone();
        return Err(ServerError::new(
            StatusCode::CONFLICT,
            "not_running",
            format!("current run is {:?}, not {:?}", current_name, requested),
        )
        .details(json!({
            "requested": requested,
            "current": RunStatusDto::from(status),
        }))
        .into());
    }
    Ok(status.name)
}

/// Whether no run is in progress. With no run title the state is Idle, or
/// Error when the instrument's error count is above zero.
fn run_ended(status: &RunStatus) -> bool {
    status.name == "-" || status.name.is_empty() || status.state.eq_ignore_ascii_case("IDLE")
}

async fn verify_run_state<F>(
    connection: &QSConnection,
    requested: &str,
    predicate: impl Fn(RunStatus) -> F,
) -> Result<(), ExecutionFailure>
where
    F: std::future::Future<Output = Result<bool, ExecutionFailure>>,
{
    let deadline = Instant::now() + CONTROL_DEADLINE;
    loop {
        let status = run_command(connection, RunStatusQuery, QUERY_DEADLINE).await?;
        if status.name != requested && !run_ended(&status) {
            return Err(
                ServerError::conflict("current run changed while verifying operation").into(),
            );
        }
        if predicate(status).await? {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(
                ServerError::timeout("run did not reach the acknowledged state")
                    .outcome("unknown")
                    .into(),
            );
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

fn command_error_failure(error: CommandError<ErrorResponse>) -> ExecutionFailure {
    match error {
        CommandError::CommandError(error) => {
            ServerError::instrument_rejection(error.to_string()).into()
        }
        error => ExecutionFailure::transport(error.to_string()),
    }
}

/// Wait for the last run to delete its protocol, for up to
/// `RUN_CLEANUP_TIMEOUT`.
///
/// At the end of a run, InstrumentServer clears the run title before the
/// run's thread deletes the run's protocol. Protocol definition and deletion
/// share the same instrument variables, so a definition sent in between can
/// fail, and one with the same name can be deleted. The run's "experiment" log
/// is removed after the protocol.
async fn wait_for_run_cleanup(connection: &QSConnection) -> Result<(), ExecutionFailure> {
    let deadline = Instant::now() + RUN_CLEANUP_TIMEOUT;
    loop {
        let loggers = run_raw_command(connection, "LOGGer:LIST*")
            .await?
            .to_bytes();
        if !String::from_utf8_lossy(&loggers)
            .split_whitespace()
            .any(|name| name == "experiment")
        {
            return Ok(());
        }
        if Instant::now() >= deadline {
            warn!(
                "the previous run's log was still open after {} s; defining the protocol anyway",
                RUN_CLEANUP_TIMEOUT.as_secs()
            );
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn run_raw_command(
    connection: &QSConnection,
    command: &str,
) -> Result<OkResponse, ExecutionFailure> {
    let mut receiver = connection
        .send_command_bytes(command.as_bytes())
        .await
        .map_err(|error| {
            ExecutionFailure::transport(format!("failed to submit SCPI command: {error}"))
        })?;
    match receiver.get_response_with_timeout(QUERY_DEADLINE).await {
        Ok(Ok(response)) => Ok(response),
        Ok(Err(error)) => Err(ServerError::instrument_rejection(error.to_string()).into()),
        Err(error) => Err(ExecutionFailure::transport(format!(
            "SCPI command {command:?} failed: {error}"
        ))),
    }
}

/// Why a command failed. After a rejection the instrument is known not to
/// have carried it out; after a transport failure it may have.
enum CommandFailure {
    Rejected(ExecutionFailure),
    Unknown(ExecutionFailure),
}

impl From<CommandFailure> for ExecutionFailure {
    fn from(failure: CommandFailure) -> Self {
        match failure {
            CommandFailure::Rejected(failure) | CommandFailure::Unknown(failure) => failure,
        }
    }
}

fn rejection(error: ErrorResponse) -> CommandFailure {
    CommandFailure::Rejected(ExecutionFailure::from(ServerError::instrument_rejection(
        error.to_string(),
    )))
}

fn transport_failure(message: impl Into<String>) -> CommandFailure {
    CommandFailure::Unknown(ExecutionFailure::transport(message))
}

async fn send<C>(
    connection: &QSConnection,
    command: C,
) -> Result<CommandReceiver<C::Response, ErrorResponse>, CommandFailure>
where
    C: CommandBuilder<Error = ErrorResponse>,
    C::Response: TryFrom<OkResponse, Error = OkParseError>,
{
    command
        .send(connection)
        .await
        .map_err(|error| transport_failure(format!("failed to submit SCPI command: {error}")))
}

/// Send `command` and wait for its final response.
async fn submit<C>(
    connection: &QSConnection,
    command: C,
    deadline: Duration,
) -> Result<C::Response, CommandFailure>
where
    C: CommandBuilder<Error = ErrorResponse>,
    C::Response: TryFrom<OkResponse, Error = OkParseError>,
{
    let mut receiver = send(connection, command).await?;
    let response = tokio::time::timeout(deadline, receiver.receive_response())
        .await
        .map_err(|_| transport_failure("SCPI command deadline exceeded"))?;
    match response {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(error)) => Err(rejection(error)),
        Err(ReceiveOkResponseError::ConnectionClosed) => {
            Err(transport_failure("SCPI connection closed before response"))
        }
        Err(ReceiveOkResponseError::Timeout) => {
            Err(transport_failure("SCPI response deadline exceeded"))
        }
        Err(error) => Err(transport_failure(format!("invalid SCPI response: {error}"))),
    }
}

/// Wait for the first reply to a command. `Ok(true)` means the instrument
/// replied NEXT and the final response is still to come; `Ok(false)` means it
/// has already replied OK.
async fn acknowledgement<T>(
    receiver: &mut CommandReceiver<T, ErrorResponse>,
    deadline: Duration,
) -> Result<bool, CommandFailure>
where
    T: TryFrom<OkResponse, Error = OkParseError>,
{
    match tokio::time::timeout(deadline, receiver.receive_next()).await {
        Err(_) | Ok(Err(ReceiveNextResponseError::Timeout)) => {
            Err(transport_failure("SCPI acknowledgement deadline exceeded"))
        }
        Ok(Err(ReceiveNextResponseError::ConnectionClosed)) => Err(transport_failure(
            "SCPI connection closed before acknowledgement",
        )),
        Ok(Ok(Err(error))) => Err(rejection(error)),
        Ok(Ok(Ok(()))) => Ok(true),
        Ok(Err(ReceiveNextResponseError::UnexpectedOk(_))) => Ok(false),
        Ok(Err(error)) => Err(transport_failure(format!(
            "invalid SCPI acknowledgement: {error}"
        ))),
    }
}

/// Send `command` and wait only for its acknowledgement.
async fn submit_ack<C>(
    connection: &QSConnection,
    command: C,
    deadline: Duration,
) -> Result<(), CommandFailure>
where
    C: CommandBuilder<Error = ErrorResponse, Response = ()>,
{
    let mut receiver = send(connection, command).await?;
    acknowledgement(&mut receiver, deadline).await.map(|_| ())
}

async fn run_command<C>(
    connection: &QSConnection,
    command: C,
    deadline: Duration,
) -> Result<C::Response, ExecutionFailure>
where
    C: CommandBuilder<Error = ErrorResponse>,
    C::Response: TryFrom<OkResponse, Error = OkParseError>,
{
    Ok(submit(connection, command, deadline).await?)
}

async fn run_ack_command<C>(
    connection: &QSConnection,
    command: C,
    deadline: Duration,
) -> Result<(), ExecutionFailure>
where
    C: CommandBuilder<Error = ErrorResponse, Response = ()>,
{
    Ok(submit_ack(connection, command, deadline).await?)
}

/// Set `phase` to `submitted` while `reply` runs, then to `accepted` or
/// `rejected` by its result. A transport failure leaves `submitted`, since
/// the instrument may have carried out the command.
async fn tracking_phase<T>(
    phase: &mut StartRunPhase,
    submitted: StartRunPhase,
    accepted: StartRunPhase,
    rejected: StartRunPhase,
    reply: impl std::future::Future<Output = Result<T, CommandFailure>>,
) -> Result<T, ExecutionFailure> {
    *phase = submitted;
    match reply.await {
        Ok(value) => {
            *phase = accepted;
            Ok(value)
        }
        Err(CommandFailure::Rejected(failure)) => {
            *phase = rejected;
            Err(failure)
        }
        Err(CommandFailure::Unknown(failure)) => Err(failure),
    }
}

async fn shutdown_connection(
    connection: QSConnection,
    health: &mut ServiceHealth,
    health_sender: &watch::Sender<ServiceHealth>,
) {
    if set_and_verify_access(&connection, AccessLevel::Observer, false)
        .await
        .is_err()
    {
        debug!("could not verify Observer during shutdown");
    }
    health.ready = false;
    health.current_access = None;
    let _ = health_sender.send(health.clone());
    connection.close().await;
}

fn jitter(base: Duration, generation: u64) -> Duration {
    let percent = 85 + ((generation.wrapping_mul(37).wrapping_add(11)) % 31);
    base.mul_f64(percent as f64 / 100.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn status_fixture() -> InstrumentStatusDto {
        InstrumentStatusDto {
            observed_at: Utc::now(),
            power_enabled: true,
            block: qslib_core::server_api::BlockDto {
                enabled: true,
                target_c: 60.0,
            },
            zone_count: 2,
            drawer: "Closed".to_string(),
            cover: "Down".to_string(),
            lamp_status: "Off".to_string(),
            sample_temperatures_c: vec![25.0, 25.0],
            block_temperatures_c: vec![25.0, 25.0],
            cover_temperature_c: 30.0,
            target_temperatures_c: [("zone1".to_string(), 61.0), ("Zone2".to_string(), 62.0)]
                .into_iter()
                .collect(),
            target_controlled: Default::default(),
            led_temperature_c: 31.0,
            indicator: qslib_core::server_api::IndicatorDto {
                color: Some("green".to_string()),
                mode: "on".to_string(),
            },
            run: RunStatusDto {
                name: "seeded run".to_string(),
                stage: 2,
                stage_name: "Stage2".to_string(),
                num_stages: 4,
                cycle: 3,
                num_cycles: 10,
                step: 1,
                point: 2,
                state: "Running".to_string(),
                remaining_time_s: Some(42),
            },
            error_count: Some(0),
            fatal_errors: Vec::new(),
        }
    }

    #[test]
    fn transport_failures_are_conservatively_outcome_unknown() {
        let failure = ExecutionFailure::transport("connection closed after submission");
        assert!(failure.reconnect);
        assert_eq!(failure.error.outcome, "unknown");
    }

    #[tokio::test]
    async fn dropped_actor_responses_have_unknown_outcome() {
        let (sender, mut jobs) = mpsc::channel(1);
        let (_health_sender, health) = watch::channel(ServiceHealth::default());
        let (shutdown, _) = watch::channel(false);
        let (_stopped_sender, stopped) = watch::channel(false);
        let service = InstrumentService {
            sender,
            health,
            events: EventHub::new(),
            shutdown,
            stopped,
        };
        let actor = tokio::spawn(async move {
            drop(jobs.recv().await.unwrap());
        });

        let error = service
            .execute(InstrumentOperation::SetPower(true))
            .await
            .unwrap_err();

        actor.await.unwrap();
        assert_eq!(error.code, "upstream_unavailable");
        assert_eq!(error.outcome, "unknown");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn filesystem_tasks_do_not_block_the_runtime_thread() {
        let started = Arc::new(AtomicBool::new(false));
        let release = Arc::new(AtomicBool::new(false));
        let task = tokio::spawn({
            let started = Arc::clone(&started);
            let release = Arc::clone(&release);
            async move {
                filesystem_task("test filesystem", move || {
                    started.store(true, Ordering::Release);
                    while !release.load(Ordering::Acquire) {
                        std::thread::yield_now();
                    }
                    42
                })
                .await
                .unwrap()
            }
        });
        while !started.load(Ordering::Acquire) {
            tokio::task::yield_now().await;
        }

        let timer_ran = tokio::time::timeout(
            Duration::from_millis(100),
            tokio::time::sleep(Duration::from_millis(1)),
        )
        .await
        .is_ok();
        release.store(true, Ordering::Release);

        assert_eq!(task.await.unwrap(), 42);
        assert!(timer_ran);
    }

    #[test]
    fn event_context_is_seeded_and_tracks_run_messages() {
        let status = status_fixture();
        let mut context = InstrumentEventContext::from_status(Some(&status));
        assert_eq!(context.run_name.as_deref(), Some("seeded run"));
        assert_eq!(context.zone_targets_c, vec![61.0, 62.0]);
        assert_eq!(
            (context.stage, context.cycle, context.step),
            (Some(2), Some(3), Some(1))
        );

        assert!(!context.observe("Run", "Starting \"new run\""));
        assert_eq!(context.run_name.as_deref(), Some("new run"));
        assert_eq!(
            (context.stage, context.cycle, context.step),
            (None, None, None)
        );

        assert!(!context.observe("Run", "Stage Stage2"));
        assert!(!context.observe("Run", "Cycle 7"));
        assert!(!context.observe("Run", "Step 3"));
        assert_eq!(
            (context.stage, context.cycle, context.step),
            (Some(2), Some(7), Some(3))
        );

        assert!(!context.observe("Run", "Stage POSTRun"));
        assert_eq!(context.stage, Some(2));
        assert_eq!((context.cycle, context.step), (None, None));
        assert!(!context.observe("Run", "Cycle 7"));
        assert!(!context.observe("Run", "Step 3"));

        assert!(!context.observe(
            "Run",
            "Ramping -zones=Cover,Zone2 -targets=105.0,72.5 -rates=0.1,1.6",
        ));
        assert_eq!(context.zone_targets_c, vec![61.0, 72.5]);

        assert!(!context.observe(
            "Run",
            "Collected -run=\"new run\" -stage=4 -cycle=8 -step=2 -point=1",
        ));
        assert_eq!(context.run_name.as_deref(), Some("new run"));
        assert_eq!(
            (context.stage, context.cycle, context.step),
            (Some(4), Some(8), Some(2))
        );
        assert!(context.observe("Run", "Ended"));
    }

    #[test]
    fn terminal_event_carries_final_context_then_clears_it() {
        let events = EventHub::new();
        let mut receiver = events.subscribe();
        let mut context = InstrumentEventContext::default();
        publish_instrument_event(
            &events,
            &mut context,
            LogMessage {
                topic: "Run".to_string(),
                timestamp: Some(1_700_000_000.0),
                message: "Starting \"replay run\"".to_string(),
            },
        );
        receiver.try_recv().unwrap();
        context.stage = Some(3);
        context.cycle = Some(4);
        context.step = Some(2);

        publish_instrument_event(
            &events,
            &mut context,
            LogMessage {
                topic: "Run".to_string(),
                timestamp: Some(1_700_000_001.0),
                message: "Ended".to_string(),
            },
        );
        let ended = receiver.try_recv().unwrap();
        assert_eq!(ended.data["context"]["run_name"], "replay run");
        assert_eq!(ended.data["context"]["stage"], 3);
        assert_eq!(ended.data["context"]["cycle"], 4);
        assert_eq!(ended.data["context"]["step"], 2);
        assert_eq!(context.run_name, None);
        assert_eq!(
            (context.stage, context.cycle, context.step),
            (None, None, None)
        );
    }

    fn preflight_with_working_folder(
        attributes: Option<&str>,
        overwrite: OverwriteMode,
    ) -> Result<(), ExecutionFailure> {
        let root = tempfile::tempdir().unwrap();
        let experiments_root = root.path().join("experiments");
        let completed_root = root.path().join("completed");
        std::fs::create_dir_all(experiments_root.join("run")).unwrap();
        std::fs::create_dir_all(&completed_root).unwrap();
        if let Some(attributes) = attributes {
            std::fs::write(
                experiments_root.join("run").join(".attributes"),
                format!("[.]\n{attributes}"),
            )
            .unwrap();
        }
        preflight_filesystem(&PreflightRunInput {
            experiment: "run".to_string(),
            overwrite,
            experiments_root,
            completed_root,
        })
    }

    #[test]
    fn incomplete_overwrite_refuses_only_a_completed_uncollected_folder() {
        let refused = preflight_with_working_folder(
            Some("state = Completed\ncollected = False\nrun = -\n"),
            OverwriteMode::Incomplete,
        )
        .unwrap_err();
        assert_eq!(refused.error.code, "uncollected_exists");
        for attributes in [
            "state = Running\ncollected = False\n",
            "state = Terminated\ncollected = False\n",
            "state = Failed\ncollected = False\n",
            "state = Created\ncollected = False\n",
            "state = Completed\ncollected = True\n",
        ] {
            assert!(
                preflight_with_working_folder(Some(attributes), OverwriteMode::Incomplete).is_ok(),
                "{attributes}"
            );
        }
        assert!(preflight_with_working_folder(None, OverwriteMode::Incomplete).is_ok());
    }

    #[test]
    fn full_overwrite_accepts_a_completed_uncollected_folder() {
        assert!(preflight_with_working_folder(
            Some("state = Completed\ncollected = False\n"),
            OverwriteMode::True
        )
        .is_ok());
        let refused = preflight_with_working_folder(
            Some("state = Completed\ncollected = False\n"),
            OverwriteMode::False,
        )
        .unwrap_err();
        assert_eq!(refused.error.code, "working_exists");
    }

    #[test]
    fn checked_restore_preserves_the_backup_when_restoration_fails() {
        let root = tempfile::tempdir().unwrap();
        let backup = root.path().join("backup");
        std::fs::write(&backup, b"original").unwrap();
        let non_directory_parent = root.path().join("not-a-directory");
        std::fs::write(&non_directory_parent, b"blocker").unwrap();
        let destination = non_directory_parent.join("destination");

        let error = restore_path_checked(&backup, &destination).unwrap_err();

        assert!(error.contains("failed to prepare restoration destination"));
        assert_eq!(std::fs::read(&backup).unwrap(), b"original");
        assert!(!destination.exists());
    }

    #[test]
    fn incomplete_rollback_is_reported_as_unknown_with_preserved_paths() {
        let root = tempfile::tempdir().unwrap();
        let backup = root.path().join("preserved-backup");
        std::fs::write(&backup, b"original").unwrap();
        let cause = ExecutionFailure::from(
            ServerError::conflict("instrument rejected the operation")
                .details(json!({"phase": "start"})),
        );

        let failure = filesystem_failure(
            "rollback was incomplete",
            vec!["rename failed".to_string()],
            [backup.as_path()],
            Some(cause),
        );

        assert_eq!(failure.error.code, "filesystem_recovery_failed");
        assert_eq!(failure.error.outcome, "unknown");
        let details = failure.error.details.unwrap();
        assert_eq!(details["recovery_errors"][0], "rename failed");
        assert_eq!(details["preserved_paths"][0], backup.display().to_string());
        assert_eq!(details["cause"]["code"], "conflict");
        assert_eq!(details["cause"]["details"]["phase"], "start");
    }
}
