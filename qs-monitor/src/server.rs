//! Logging from the qslib-server event stream.

use crate::Connectivity;
use crate::alerts::{AlertSettings, ErrorWatch, STATE_CHECK_INTERVAL};
use crate::config::MachineConfig;
use crate::convert::{
    CollectionPosition, collection_points, collection_position, error_to_lineprotocol,
    ledstatus_to_lineprotocol, parse_run_message, run_to_lineprotocol, temperature_to_lineprotocol,
    time_to_lineprotocol,
};
use crate::delivery::Delivery;
use crate::state::{MachineState, plate_setup_snapshot_points, state_snapshot_points};
use crate::system_logs::{LogSource, spawn_copy};
use anyhow::Result;
use influxdb2::models::DataPoint;
use log::{error, info, warn};
use qslib::com::FilterDataFilename;
use qslib::commands::ErrorLogEntry;
use qslib::data::FilterDataCollection;
use qslib::parser::LogMessage;
use qslib::plate_setup::PlateSetup;
use qslib::server_api::{CapabilitiesDto, InstrumentStatusDto, ListEntryDto};
use qslib::server_client::{ServerClient, ServerEvent};
use thiserror::Error;
use tokio::time::Duration;
use tokio_util::sync::CancellationToken;

const COLLECTED_FETCH_ATTEMPTS: usize = 20;
const COLLECTED_FETCH_RETRY_DELAY: Duration = Duration::from_millis(250);
const COLLECTED_MANIFEST_STABLE_OBSERVATIONS: usize = 3;
/// Failed attempts to fetch one event's collected data, each followed by a
/// reconnection, after which the event is delivered without that data.
const COLLECTION_FAILURE_LIMIT: u32 = 5;

#[derive(Debug, Error)]
enum ServerEventProcessingError {
    #[error("malformed event: {0:#}")]
    Permanent(anyhow::Error),
    #[error("transient acquisition failure: {0:#}")]
    Retryable(anyhow::Error),
}

impl ServerEventProcessingError {
    fn permanent(error: impl Into<anyhow::Error>) -> Self {
        Self::Permanent(error.into())
    }

    fn retryable(error: impl Into<anyhow::Error>) -> Self {
        Self::Retryable(error.into())
    }
}

type ServerEventProcessingResult<T> = std::result::Result<T, ServerEventProcessingError>;

async fn check_server_features(server: &ServerClient, machine: &str) -> Result<()> {
    let capabilities = server.capabilities::<CapabilitiesDto>().await?;
    let checks = [
        (
            capabilities.sse || server.has_link("events").await.unwrap_or(false),
            "SSE events",
        ),
        (
            capabilities.supports("instrument")
                || server.has_link("instrument-status").await.unwrap_or(false),
            "instrument status",
        ),
        (
            capabilities.sse_cursor_format == "epoch-sequence",
            "epoch-sequence SSE cursors",
        ),
        (
            capabilities.sse_event_context,
            "event-time context on SSE events",
        ),
        (
            capabilities.sse_initial_snapshot,
            "a status snapshot at the start of SSE streams",
        ),
    ];
    let missing: Vec<&str> = checks
        .iter()
        .filter(|(present, _)| !present)
        .map(|(_, feature)| *feature)
        .collect();
    if !missing.is_empty() {
        anyhow::bail!(
            "qslib-server for {machine} does not provide: {}",
            missing.join(", ")
        );
    }
    Ok(())
}

/// Where a machine's event stream has got to, kept across reconnections.
#[derive(Default)]
pub(crate) struct StreamPosition {
    /// The last event handed to delivery; reconnecting with it replays later
    /// events.
    cursor: Option<String>,
    /// An event whose collected data could not be fetched, and the number of
    /// times that has happened.
    failed: Option<(String, u32)>,
}

impl StreamPosition {
    pub(crate) fn cursor(&self) -> Option<&str> {
        self.cursor.as_deref()
    }

    fn failures(&self, cursor: &str) -> u32 {
        match &self.failed {
            Some((failed, count)) if failed == cursor => *count,
            _ => 0,
        }
    }
}

/// Follows the server's event stream until it ends or fails.
pub(crate) async fn run_server_session(
    server: ServerClient,
    config: &MachineConfig,
    position: &mut StreamPosition,
    delivery: &Delivery,
    connectivity: &Connectivity,
    error_watch: &mut ErrorWatch,
    cancellation: &CancellationToken,
) -> Result<()> {
    check_server_features(&server, &config.name).await?;

    let (mut events, mut state) = if let Some(cursor) = position.cursor.clone() {
        // Replay uses the state attached to each historical event.
        let status = server.instrument_status::<InstrumentStatusDto>().await?;
        let mut state = MachineState::new(status.zone_count);
        let _ = refresh_state_server(&server, &status, &mut state, &config.name).await;
        (server.event_stream(Some(cursor)), state)
    } else {
        // The initial reset establishes the snapshot/live-stream boundary.
        let mut events = server.event_stream(None);
        let boundary = tokio::select! {
            _ = cancellation.cancelled() => return Ok(()),
            event = events.next() => event?,
        };
        if boundary.event != "reset" {
            anyhow::bail!("qslib-server did not begin a fresh SSE stream with a reset snapshot");
        }
        let boundary_cursor = boundary
            .id
            .clone()
            .ok_or_else(|| anyhow::anyhow!("initial SSE reset omitted its cursor"))?;
        let status = status_from_reset_event(&boundary)?;
        let mut state = MachineState::new(status.zone_count);
        // Deliver the boundary before secondary lookups can fail.
        update_state_from_server_status(&mut state, &status);
        delivery.send_points(state_snapshot_points(
            &state,
            &config.name,
            chrono::Utc::now(),
        ))?;
        position.cursor = Some(boundary_cursor);
        if state.run_name.is_some() {
            ensure_server_plate_setup(&server, &mut state).await;
            delivery.send_points(plate_setup_snapshot_points(
                &state,
                &config.name,
                chrono::Utc::now(),
            ))?;
        }
        (events, state)
    };

    info!("Server logging task started for {}", config.name);
    connectivity.insert(config.name.clone(), true);
    let mut state_interval = tokio::time::interval_at(
        tokio::time::Instant::now() + STATE_CHECK_INTERVAL,
        STATE_CHECK_INTERVAL,
    );
    loop {
        error_watch.notify(delivery, &config.name, state.instrument_state.as_deref());
        let event = tokio::select! {
            _ = cancellation.cancelled() => return Ok(()),
            event = events.next() => event?,
            _ = state_interval.tick() => {
                match server.instrument_status::<InstrumentStatusDto>().await {
                    Ok(status) => {
                        let points =
                            refresh_state_server(&server, &status, &mut state, &config.name).await;
                        delivery.send_points(points)?;
                    }
                    Err(error) => {
                        state.instrument_state = None;
                        warn!("Could not read the status of {}: {error}", config.name);
                    }
                }
                error_watch.state_read(state.instrument_state.as_deref(), &mut state_interval);
                continue;
            }
        };
        let Some(event_cursor) = event.id.clone() else {
            anyhow::bail!("qslib-server returned an SSE event without a cursor");
        };
        match event.event.as_str() {
            "reset" | "connection" => {
                // Either event may follow a server redeployment with new links.
                server.invalidate_discovery();
                let status = if event.event == "reset" {
                    status_from_reset_event(&event)?
                } else {
                    server.instrument_status::<InstrumentStatusDto>().await?
                };
                let points = refresh_state_server(&server, &status, &mut state, &config.name).await;
                delivery.send_points(points)?;
            }
            "operation" => {}
            _ => {
                let failures = position.failures(&event_cursor);
                let give_up = failures >= COLLECTION_FAILURE_LIMIT;
                let result = process_event(
                    &event,
                    &server,
                    &mut state,
                    config,
                    &error_watch.settings,
                    give_up,
                )
                .await;
                if matches!(&result, Ok(Some(processed)) if processed.fatal) {
                    error_watch.fatal_error(&mut state_interval);
                }
                if matches!(result, Err(ServerEventProcessingError::Retryable(_))) {
                    position.failed = Some((event_cursor.clone(), failures + 1));
                }
                handle_processed_event(delivery, &config.name, &event, result)?;
            }
        }
        position.cursor = Some(event_cursor);
        position.failed = None;
    }
}

/// A converted event, with the message to pass to Matrix if any.
struct ProcessedEvent {
    points: Vec<DataPoint>,
    run_message: Option<String>,
    /// Whether the event is a Fatal error.
    fatal: bool,
}

async fn process_event(
    event: &ServerEvent,
    server: &ServerClient,
    state: &mut MachineState,
    config: &MachineConfig,
    alerts: &AlertSettings,
    give_up_collection: bool,
) -> ServerEventProcessingResult<Option<ProcessedEvent>> {
    let topic = match event.event.as_str() {
        "temperature" => "Temperature",
        "time" => "Time",
        "run" => "Run",
        "error" => "Error",
        "ledstatus" => "LEDStatus",
        _ => return Ok(None),
    };
    let payload = event.data.get("data").unwrap_or(&event.data);
    if update_state_from_event_context(state, payload) {
        ensure_server_plate_setup(server, state).await;
    }
    let message = payload
        .get("message")
        .and_then(|value| value.as_str())
        .ok_or_else(|| {
            ServerEventProcessingError::permanent(anyhow::anyhow!("known SSE event has no message"))
        })?;
    let instrument_timestamp = payload
        .get("instrument_timestamp")
        .and_then(|value| value.as_f64());
    let timestamp = instrument_timestamp
        .and_then(|seconds| {
            let whole = seconds.trunc() as i64;
            let nanos = ((seconds.fract().max(0.0)) * 1e9) as u32;
            chrono::DateTime::from_timestamp(whole, nanos)
        })
        .unwrap_or_else(chrono::Utc::now);
    if topic == "Error" {
        let entry = ErrorLogEntry::from_message(instrument_timestamp, message);
        let points = error_to_lineprotocol(&entry, &config.name, timestamp, state)
            .map_err(ServerEventProcessingError::permanent)?;
        if entry.is_fatal()
            && let Some(settings) = &alerts.system_logs
        {
            let source = LogSource::Server(server.clone());
            spawn_copy(settings, &config.name, source, &entry, timestamp);
        }
        return Ok(Some(ProcessedEvent {
            points,
            run_message: Some(format!("Error: {entry}")),
            fatal: entry.is_fatal(),
        }));
    }
    let message = LogMessage {
        topic: topic.to_string(),
        timestamp: instrument_timestamp,
        message: message.to_string(),
    };

    let points = server_event_points(
        topic,
        &message,
        &config.name,
        timestamp,
        state,
        server,
        give_up_collection,
    )
    .await?;
    Ok(Some(ProcessedEvent {
        points,
        run_message: (topic == "Run").then_some(message.message),
        fatal: false,
    }))
}

/// Hands a processed event to delivery. A retryable failure is returned, so
/// that the caller reconnects from the previous cursor and the event is
/// replayed; a malformed event is logged and skipped.
fn handle_processed_event(
    delivery: &Delivery,
    machine: &str,
    event: &ServerEvent,
    result: ServerEventProcessingResult<Option<ProcessedEvent>>,
) -> Result<()> {
    match result {
        Ok(None) => Ok(()),
        Ok(Some(processed)) => {
            delivery.send_points(processed.points)?;
            if let (Some(message), Some(cursor)) = (processed.run_message, &event.id) {
                delivery.send_run_message(machine, cursor, &message);
            }
            Ok(())
        }
        Err(ServerEventProcessingError::Permanent(error)) => {
            error!(
                "Discarding malformed server event for {machine}: {error:#}; event: {}",
                serde_json::json!({"id": event.id, "event": event.event, "data": event.data})
            );
            Ok(())
        }
        Err(ServerEventProcessingError::Retryable(error)) => {
            Err(error.context("server event acquisition will be retried from the last cursor"))
        }
    }
}

fn status_from_reset_event(event: &ServerEvent) -> Result<InstrumentStatusDto> {
    let payload = event.data.get("data").unwrap_or(&event.data);
    let status = payload
        .get("status")
        .ok_or_else(|| anyhow::anyhow!("SSE reset omitted its status snapshot"))?;
    serde_json::from_value(status.clone())
        .map_err(|error| anyhow::anyhow!("invalid status snapshot in SSE reset: {error}"))
}

fn update_state_from_server_status(state: &mut MachineState, status: &InstrumentStatusDto) {
    state.run_name = (status.run.name != "-").then(|| status.run.name.clone());
    state.stage = (status.run.stage >= 0).then_some(status.run.stage);
    state.cycle = (status.run.cycle >= 0).then_some(status.run.cycle);
    state.step = (status.run.step >= 0).then_some(status.run.step);
    state.instrument_state = Some(status.run.state.clone());
    state.zone_targets = (1..=status.zone_count)
        .map(|zone| {
            status
                .target_temperatures_c
                .get(&format!("Zone{zone}"))
                .copied()
                .unwrap_or_default()
        })
        .collect();
}

fn update_state_from_event_context(state: &mut MachineState, payload: &serde_json::Value) -> bool {
    let Some(context) = payload.get("context").and_then(|value| value.as_object()) else {
        return false;
    };
    let previous_run = state.run_name.clone();
    if let Some(value) = context.get("run_name") {
        let run_name = value.as_str().map(str::to_string);
        if state.plate_setup_run.as_deref() != run_name.as_deref() {
            state.clear_plate_setup();
        }
        state.run_name = run_name;
    }
    if let Some(value) = context.get("stage") {
        state.stage = value.as_i64();
    }
    if let Some(value) = context.get("cycle") {
        state.cycle = value.as_i64();
    }
    if let Some(value) = context.get("step") {
        state.step = value.as_i64();
    }
    if let Some(targets) = context
        .get("zone_targets_c")
        .and_then(|value| value.as_array())
    {
        let parsed = targets
            .iter()
            .map(|value| value.as_f64())
            .collect::<Option<Vec<_>>>();
        if let Some(targets) = parsed {
            state.zone_targets = targets;
        }
    }
    state.run_name != previous_run
}

async fn ensure_server_plate_setup(server: &ServerClient, state: &mut MachineState) {
    let Some(run) = state.run_name.clone() else {
        return;
    };
    if state.has_plate_setup_for(Some(&run)) {
        return;
    }
    state.clear_plate_setup();
    let path = format!("{run}/apldbio/sds/plate_setup.xml");
    match server.get_file("experiments", &path, None).await {
        Ok(bytes) => match std::str::from_utf8(&bytes)
            .ok()
            .and_then(|xml| PlateSetup::from_xml(xml).ok())
        {
            Some(plate) => {
                state.plate_setup = Some(plate);
                state.plate_setup_run = Some(run);
            }
            None => warn!("Could not parse plate setup returned by qslib-server"),
        },
        Err(error) => warn!("Could not fetch plate setup through qslib-server: {error}"),
    }
}

async fn refresh_state_server(
    server: &ServerClient,
    status: &InstrumentStatusDto,
    state: &mut MachineState,
    machine_name: &str,
) -> Vec<DataPoint> {
    update_state_from_server_status(state, status);
    if state.run_name.is_some() {
        ensure_server_plate_setup(server, state).await;
    } else {
        state.clear_plate_setup();
    }
    state_snapshot_points(state, machine_name, chrono::Utc::now())
}

async fn server_event_points(
    topic: &str,
    message: &LogMessage,
    machine_name: &str,
    timestamp: chrono::DateTime<chrono::Utc>,
    state: &mut MachineState,
    server: &ServerClient,
    give_up_collection: bool,
) -> ServerEventProcessingResult<Vec<DataPoint>> {
    let collected = if topic == "Run" {
        let (action, content) =
            parse_run_message(message).map_err(ServerEventProcessingError::permanent)?;
        (action == "Collected")
            .then(|| collection_position(&content))
            .transpose()
            .map_err(ServerEventProcessingError::permanent)?
    } else {
        None
    };

    let mut points = match topic {
        "Temperature" => temperature_to_lineprotocol(message, machine_name, timestamp, state),
        "Time" => time_to_lineprotocol(message, machine_name, timestamp),
        "LEDStatus" => ledstatus_to_lineprotocol(message, machine_name, timestamp),
        "Run" => run_to_lineprotocol(message, machine_name, timestamp, None, state).await,
        _ => unreachable!(),
    }
    .map_err(ServerEventProcessingError::permanent)?;

    if let Some(position) = collected {
        let run = state.run_name.clone().ok_or_else(|| {
            ServerEventProcessingError::permanent(anyhow::anyhow!(
                "collected event has no current run title"
            ))
        })?;
        ensure_server_plate_setup(server, state).await;
        match fetch_server_collection(server, &run, position, timestamp, machine_name, state).await
        {
            Ok(collection) => points.extend(collection),
            Err(error) if give_up_collection => error!(
                "Delivering the Collected event for {run} at {position:?} on {machine_name} without its filter data, after {COLLECTION_FAILURE_LIMIT} failed attempts: {error:#}"
            ),
            Err(error) => return Err(ServerEventProcessingError::retryable(error)),
        }
    }

    Ok(points)
}

async fn docollect_server(
    filter_root: &str,
    filter_paths: &[String],
    server: &ServerClient,
    run: &str,
    timestamp: chrono::DateTime<chrono::Utc>,
    machine_name: &str,
    state: &MachineState,
) -> Result<Vec<DataPoint>> {
    let paths: Vec<String> = filter_paths
        .iter()
        .map(|entry_path| format!("{filter_root}/{entry_path}"))
        .collect();
    let files = server.get_files("experiments", &paths).await?;
    let mut plates = Vec::with_capacity(paths.len());
    for bytes in files {
        let collection: FilterDataCollection =
            quick_xml::de::from_str(&String::from_utf8_lossy(&bytes))?;
        let mut plate_data = collection
            .plate_point_data
            .into_iter()
            .next()
            .and_then(|point| point.plate_data.into_iter().next())
            .ok_or_else(|| anyhow::anyhow!("filter data contains no PlateData"))?;
        plate_data.timestamp = Some(
            timestamp.timestamp() as f64 + f64::from(timestamp.timestamp_subsec_nanos()) / 1e9,
        );
        plates.push(plate_data);
    }
    collection_points(
        &plates,
        Some(run),
        state.plate_setup.as_ref(),
        &state.zone_targets,
        timestamp,
        machine_name,
    )
}

async fn fetch_server_collection(
    server: &ServerClient,
    run: &str,
    position: CollectionPosition,
    timestamp: chrono::DateTime<chrono::Utc>,
    machine_name: &str,
    state: &MachineState,
) -> Result<Vec<DataPoint>> {
    let filter_root = format!("{run}/apldbio/sds/filter");
    let mut last_error = None;
    let mut stability = CollectionManifestStability::default();

    for attempt in 1..=COLLECTED_FETCH_ATTEMPTS {
        match list_collection_filter_paths(server, &filter_root, position).await {
            Ok(paths) if stability.observe(&paths) => {
                match docollect_server(
                    &filter_root,
                    &paths,
                    server,
                    run,
                    timestamp,
                    machine_name,
                    state,
                )
                .await
                {
                    Ok(points) => return Ok(points),
                    Err(error) => last_error = Some(error),
                }
            }
            Ok(paths) => {
                last_error = Some(anyhow::anyhow!(
                    "filter data manifest is not yet stable ({} matching files)",
                    paths.len()
                ));
            }
            Err(error) => last_error = Some(error),
        }
        if attempt < COLLECTED_FETCH_ATTEMPTS {
            tokio::time::sleep(COLLECTED_FETCH_RETRY_DELAY).await;
        }
    }

    Err(anyhow::anyhow!(
        "collected data remained unavailable after {} attempts: {:#}",
        COLLECTED_FETCH_ATTEMPTS,
        last_error.expect("a failed collection attempt records its error")
    ))
}

async fn list_collection_filter_paths(
    server: &ServerClient,
    filter_root: &str,
    position: CollectionPosition,
) -> Result<Vec<String>> {
    let entries = server
        .list_context_dir::<ListEntryDto>("experiments", filter_root, "*", false)
        .await?;
    let mut paths = entries
        .into_iter()
        .filter_map(|entry| {
            let filename = entry.path.rsplit('/').next()?;
            let reference = FilterDataFilename::from_string(filename).ok()?;
            filter_file_matches_collection(&reference, position).then_some(entry.path)
        })
        .collect::<Vec<_>>();
    paths.sort();
    Ok(paths)
}

#[derive(Default)]
struct CollectionManifestStability {
    last: Vec<String>,
    observations: usize,
}

impl CollectionManifestStability {
    fn observe(&mut self, paths: &[String]) -> bool {
        if paths.is_empty() {
            self.last.clear();
            self.observations = 0;
            return false;
        }
        if paths == self.last {
            self.observations += 1;
        } else {
            self.last = paths.to_vec();
            self.observations = 1;
        }
        self.observations >= COLLECTED_MANIFEST_STABLE_OBSERVATIONS
    }
}

fn filter_file_matches_collection(
    reference: &FilterDataFilename,
    position: CollectionPosition,
) -> bool {
    reference.stage as i64 == position.stage
        && reference.cycle as i64 == position.cycle
        && reference.step as i64 == position.step
        && reference.point as i64 == position.point
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn initial_reset_supplies_the_atomic_status_boundary() {
        let event = ServerEvent {
            id: Some("epoch:0".into()),
            event: "reset".into(),
            data: serde_json::json!({
                "data": {
                    "reason": "initial_snapshot",
                    "status": {
                        "observed_at": "2026-07-17T12:00:00Z",
                        "power_enabled": false,
                        "block": {"enabled": false, "target_c": 25.0},
                        "zone_count": 6,
                        "drawer": "Closed",
                        "cover": "Down",
                        "lamp_status": "off",
                        "sample_temperatures_c": [25.0, 25.0, 25.0, 25.0, 25.0, 25.0],
                        "block_temperatures_c": [25.0, 25.0, 25.0, 25.0, 25.0, 25.0],
                        "cover_temperature_c": 30.0,
                        "target_temperatures_c": {},
                        "target_controlled": {},
                        "led_temperature_c": 31.0,
                        "indicator": {"color": null, "mode": "off"},
                        "run": {
                            "name": "-", "stage": -1, "stage_name": "Idle",
                            "num_stages": -1, "cycle": -1, "num_cycles": -1,
                            "step": -1, "point": -1, "state": "Idle"
                        }
                    }
                }
            }),
        };

        assert_eq!(status_from_reset_event(&event).unwrap().zone_count, 6);
    }

    fn position(stage: i64, cycle: i64, step: i64, point: i64) -> CollectionPosition {
        CollectionPosition {
            stage,
            cycle,
            step,
            point,
        }
    }

    #[test]
    fn filter_file_match_requires_the_complete_collection_position() {
        let reference =
            FilterDataFilename::from_string("S02_C015_T03_P0042_M4_X1_filterdata.xml").unwrap();

        assert!(filter_file_matches_collection(
            &reference,
            position(2, 15, 3, 42)
        ));
        assert!(!filter_file_matches_collection(
            &reference,
            position(2, 15, 3, 43)
        ));
        assert!(!filter_file_matches_collection(
            &reference,
            position(2, 16, 3, 42)
        ));
    }

    #[test]
    fn collection_waits_for_a_stable_nonempty_filter_manifest() {
        let mut stability = CollectionManifestStability::default();
        let first = vec!["filter-a.xml".to_string()];
        let complete = vec!["filter-a.xml".to_string(), "filter-b.xml".to_string()];

        assert!(!stability.observe(&[]));
        assert!(!stability.observe(&first));
        assert!(!stability.observe(&first));
        // A staggered second file resets the stability window.
        assert!(!stability.observe(&complete));
        assert!(!stability.observe(&complete));
        assert!(stability.observe(&complete));
    }

    #[test]
    fn replay_context_restores_event_time_run_position_and_targets() {
        let mut state = MachineState::default_idle();
        state.run_name = Some("current-but-wrong".into());
        state.plate_setup_run = Some("current-but-wrong".into());
        let payload = serde_json::json!({
            "message": "Collected -run=finished -stage=2 -cycle=40 -step=2 -point=1",
            "context": {
                "run_name": "finished",
                "stage": 2,
                "cycle": 40,
                "step": 2,
                "zone_targets_c": [60.0, 60.1, 60.2]
            }
        });

        assert!(update_state_from_event_context(&mut state, &payload));
        assert_eq!(state.run_name.as_deref(), Some("finished"));
        assert_eq!(
            (state.stage, state.cycle, state.step),
            (Some(2), Some(40), Some(2))
        );
        assert_eq!(state.zone_targets, vec![60.0, 60.1, 60.2]);
        assert!(state.plate_setup_run.is_none());

        assert!(!update_state_from_event_context(&mut state, &payload));
    }

    fn run_event(cursor: &str) -> ServerEvent {
        ServerEvent {
            id: Some(cursor.into()),
            event: "run".into(),
            data: serde_json::json!({"data": {"message": "Ended"}}),
        }
    }

    fn processed(message: &str) -> ServerEventProcessingResult<Option<ProcessedEvent>> {
        let point = DataPoint::builder("run_action")
            .tag("machine", "qpcr-test")
            .field("value", 1_i64)
            .timestamp(100)
            .build()
            .unwrap();
        Ok(Some(ProcessedEvent {
            points: vec![point],
            run_message: Some(message.into()),
            fatal: false,
        }))
    }

    #[test]
    fn collection_failures_are_counted_for_one_event_only() {
        let mut position = StreamPosition::default();
        assert_eq!(position.failures("epoch:5"), 0);
        position.failed = Some(("epoch:5".into(), 3));
        assert_eq!(position.failures("epoch:5"), 3);
        assert_eq!(position.failures("epoch:6"), 0);
    }

    #[test]
    fn processed_server_events_reach_both_sinks() {
        let delivery = Delivery::new(true, Some("!room:example.org".into()));
        handle_processed_event(
            &delivery,
            "qpcr-test",
            &run_event("epoch:2"),
            processed("Ended"),
        )
        .unwrap();
        let influx = delivery.influx.as_ref().unwrap().peek(10).unwrap().1;
        assert_eq!(influx, ["run_action,machine=qpcr-test value=1i 100"]);
        let (_, matrix) = delivery.matrix.as_ref().unwrap();
        assert_eq!(matrix.peek(10).unwrap().1[0].body, "qpcr-test: Ended");
    }

    #[test]
    fn retryable_failures_are_returned_and_malformed_events_skipped() {
        let delivery = Delivery::new(true, Some("!room:example.org".into()));
        let outage = Err(ServerEventProcessingError::retryable(anyhow::anyhow!(
            "qslib-server is unavailable"
        )));
        assert!(
            handle_processed_event(&delivery, "qpcr-test", &run_event("epoch:2"), outage).is_err()
        );
        let malformed = Err(ServerEventProcessingError::permanent(anyhow::anyhow!(
            "missing collection stage"
        )));
        handle_processed_event(&delivery, "qpcr-test", &run_event("epoch:3"), malformed).unwrap();
        assert_eq!(delivery.pending(), 0);
    }
}
