//! Logging from a direct SCPI connection to the instrument.

use crate::alerts::{ErrorWatch, STATE_CHECK_INTERVAL};
use crate::config::{MachineConfig, connect_direct};
use crate::convert::{
    CollectionPosition, collection_points, error_to_lineprotocol, ledstatus_to_lineprotocol,
    run_to_lineprotocol, temperature_to_lineprotocol, time_to_lineprotocol,
};
use crate::delivery::Delivery;
use crate::state::{MachineState, state_snapshot_points};
use crate::system_logs::{LogSource, spawn_copy};
use crate::{Connections, Connectivity};
use anyhow::Result;
use influxdb2::models::DataPoint;
use log::{debug, error, info, warn};
use qslib::com::{CommandError, FilterDataFilename, QSConnection};
use qslib::com_ext::QSConnectionExt;
use qslib::commands::{
    AccessLevel, AccessLevelSet, CommandBuilder, ControlZonesQuery, ErrorLogEntry,
    QuickStatusQuery, RunStatusQuery,
};
use qslib::parser::LogMessage;
use std::sync::Arc;
use tokio::time::Duration;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;
use tokio_util::sync::CancellationToken;

/// Connects once and logs until the connection ends.
pub(crate) async fn run_direct_session(
    config: &MachineConfig,
    connections: &Connections,
    delivery: &Delivery,
    connectivity: &Connectivity,
    error_watch: &mut ErrorWatch,
    cancellation: &CancellationToken,
) -> Result<()> {
    let connection = tokio::select! {
        _ = cancellation.cancelled() => return Ok(()),
        result = connect_direct(&config.host) => Arc::new(result?),
    };
    let result = async {
        AccessLevelSet::new(AccessLevel::Observer)
            .send(&connection)
            .await?
            .receive_response()
            .await??;

        let num_zones = match ControlZonesQuery.send(&connection).await {
            Ok(mut v) => match v.receive_response().await {
                Ok(Ok(n)) => n,
                _ => 6,
            },
            _ => 6,
        };

        let log_sub = connection
            .subscribe_log_with_options(&["Temperature", "Time", "Run", "Error", "LEDStatus"], true)
            .await?;

        let mut state = MachineState::new(num_zones);
        let initial_points =
            refresh_state(&connection, &mut state, &config.name, chrono::Utc::now()).await;
        delivery.send_points(initial_points)?;
        error_watch.notify(delivery, &config.name, state.instrument_state.as_deref());

        connections.insert(config.name.clone(), (connection.clone(), config.clone()));
        connectivity.insert(config.name.clone(), true);
        info!("Logging task started for {}", config.name);
        let result = log_loop(
            log_sub,
            delivery,
            config,
            connection.clone(),
            state,
            error_watch,
            cancellation,
        )
        .await;
        connections.remove(&config.name);
        result
    }
    .await;
    connection.disconnect().await;
    result
}

async fn log_loop(
    mut log_sub: tokio_stream::StreamMap<
        String,
        tokio_stream::wrappers::BroadcastStream<LogMessage>,
    >,
    delivery: &Delivery,
    config: &MachineConfig,
    con: Arc<QSConnection>,
    mut state: MachineState,
    error_watch: &mut ErrorWatch,
    cancellation: &CancellationToken,
) -> Result<()> {
    let machine_name = config.name.as_ref();
    let mut last_message = tokio::time::Instant::now();
    let timeout = Duration::from_secs(60);
    let mut check_interval = tokio::time::interval(Duration::from_secs(5));
    let mut state_interval = tokio::time::interval_at(
        tokio::time::Instant::now() + STATE_CHECK_INTERVAL,
        STATE_CHECK_INTERVAL,
    );
    loop {
        tokio::select! {
            _ = cancellation.cancelled() => return Ok(()),
            msg = log_sub.next() => {
                let Some((_, msg)) = msg else {
                    warn!("Machine {} disconnected", config.name);
                    return Ok(());
                };
                let msg = match msg {
                    Ok(msg) => msg,
                    Err(BroadcastStreamRecvError::Lagged(n)) => {
                        anyhow::bail!("Machine {} direct subscription lost {n} messages", config.name);
                    }
                };

                debug!("Message: {:?}", msg);
                last_message = tokio::time::Instant::now();

                let timestamp = msg.timestamp
                    .and_then(|ts| chrono::DateTime::from_timestamp(ts as i64, ((ts % 1.0) * 1e9) as u32))
                    .unwrap_or_else(chrono::Utc::now);

                if msg.topic == "Error" {
                    let entry = ErrorLogEntry::from_message(msg.timestamp, &msg.message);
                    match error_to_lineprotocol(&entry, machine_name, timestamp, &state) {
                        Ok(points) => delivery.send_points(points)?,
                        Err(error) => error!(
                            "Could not record error from {}: {error}; message: {:?}",
                            config.name, msg.message
                        ),
                    }
                    let timestamp_ns = timestamp.timestamp_nanos_opt().unwrap_or_default();
                    let key = format!("direct:{timestamp_ns}:Error:{}", msg.message);
                    delivery.send_run_message(machine_name, &key, &format!("Error: {entry}"));
                    if entry.is_fatal() {
                        if let Some(settings) = &error_watch.settings.system_logs {
                            let source = LogSource::Direct(config.host.clone());
                            spawn_copy(settings, machine_name, source, &entry, timestamp);
                        }
                        error_watch.fatal_error(&mut state_interval);
                    }
                    continue;
                }

                let converted = match msg.topic.as_str() {
                    "Temperature" => temperature_to_lineprotocol(&msg, machine_name, timestamp, &state),
                    "Time" => time_to_lineprotocol(&msg, machine_name, timestamp),
                    "Run" => run_to_lineprotocol(&msg, machine_name, timestamp, Some(con.clone()), &mut state).await,
                    "LEDStatus" => ledstatus_to_lineprotocol(&msg, machine_name, timestamp),
                    _ => continue,
                };
                match converted {
                    Ok(points) => {
                        delivery.send_points(points)?;
                        if msg.topic == "Run" {
                            let timestamp_ns = timestamp.timestamp_nanos_opt().unwrap_or_default();
                            let key = format!("direct:{timestamp_ns}:{}", msg.message);
                            delivery.send_run_message(machine_name, &key, &msg.message);
                        }
                    }
                    Err(error) => error!(
                        "Discarding malformed direct event for {}: {error}; message: {:?}",
                        config.name, msg.message
                    ),
                }
                if msg.topic == "Run" {
                    error_watch.notify(delivery, machine_name, state.instrument_state.as_deref());
                }
            }
            _ = state_interval.tick() => {
                delivery.send_points(refresh_state(&con, &mut state, machine_name, chrono::Utc::now()).await)?;
                error_watch.notify(delivery, machine_name, state.instrument_state.as_deref());
                error_watch.state_read(state.instrument_state.as_deref(), &mut state_interval);
            }
            _ = check_interval.tick() => {
                if last_message.elapsed() > timeout {
                    warn!("No messages received from {} in {} seconds, disconnecting", config.name, timeout.as_secs_f32());
                    return Ok(());
                }
            }
        }
    }
}

/// Queries the instrument for its current state, and returns points
/// describing it.
pub(crate) async fn refresh_state(
    con: &QSConnection,
    state: &mut MachineState,
    machine_name: &str,
    timestamp: chrono::DateTime<chrono::Utc>,
) -> Vec<DataPoint> {
    match QuickStatusQuery.send(con).await {
        Ok(mut v) => match v.receive_response().await {
            Ok(Ok(qs)) => state.update_from_quick_status(&qs),
            Ok(Err(e)) => warn!("QuickStatus returned error: {}", e),
            Err(e) => warn!("Error receiving QuickStatus response: {}", e),
        },
        Err(e) => warn!("Error sending QuickStatusQuery: {}", e),
    }

    state.instrument_state = match RunStatusQuery.send(con).await {
        Ok(mut v) => match v.receive_response().await {
            Ok(Ok(status)) => Some(status.state),
            Ok(Err(e)) => {
                warn!("Run status returned error: {}", e);
                None
            }
            Err(e) => {
                warn!("Error receiving run status response: {}", e);
                None
            }
        },
        Err(e) => {
            warn!("Error sending run status query: {}", e);
            None
        }
    };

    match con.get_current_run_name().await {
        Ok(name) => state.run_name = name,
        Err(e) => warn!("Error getting current run name: {}", e),
    }

    // Plate setup is immutable within a run.
    match state.run_name.clone() {
        Some(run) if !state.has_plate_setup_for(Some(&run)) => {
            match con.get_plate_setup(Some(run.clone())).await {
                Ok(ps) => {
                    state.plate_setup = Some(ps);
                    state.plate_setup_run = Some(run);
                }
                Err(e) => warn!("Error getting plate setup: {}", e),
            }
        }
        Some(_) => {}
        None => state.clear_plate_setup(),
    }

    state_snapshot_points(state, machine_name, timestamp)
}

pub(crate) async fn docollect(
    position: CollectionPosition,
    con: &QSConnection,
    timestamp: chrono::DateTime<chrono::Utc>,
    machine_name: &str,
    state: &MachineState,
) -> Result<Vec<DataPoint>> {
    let CollectionPosition {
        stage,
        cycle,
        step,
        point,
    } = position;
    info!("Collecting data for stage {stage}, cycle {cycle}, step {step}, point {point}");
    let pattern = format!(
        "${{FilterFolder}}/S{stage:02}_C{cycle:03}_T{step:02}_P{point:04}_*_filterdata.xml"
    );
    // The instrument publishes Collected only after writing the files.
    let files = match con.get_expfile_list(&pattern).await {
        Ok(files) => files,
        Err(CommandError::CommandError(error)) if error.error == "NoMatch" => Vec::new(),
        Err(error) => anyhow::bail!("Error getting file list: {error}"),
    };
    if files.is_empty() {
        anyhow::bail!("No filter data files match {pattern}");
    }
    let filter_files: Vec<FilterDataFilename> = files
        .iter()
        .map(|file| {
            FilterDataFilename::from_string(file)
                .map_err(|error| anyhow::anyhow!("Invalid filter-data path {file:?}: {error}"))
        })
        .collect::<Result<_>>()?;

    let run = con
        .get_current_run_name()
        .await
        .map_err(|e| anyhow::anyhow!("Error getting current run name: {:?}", e))?;

    let fetched_plate_setup;
    let plate_setup = if state.has_plate_setup_for(run.as_deref()) {
        state.plate_setup.as_ref()
    } else {
        fetched_plate_setup = con
            .get_plate_setup(run.clone())
            .await
            .inspect_err(|e| error!("Error getting plate setup: {:?}", e))
            .ok();
        fetched_plate_setup.as_ref()
    };

    let setpoints = con
        .get_current_temperature_setpoints()
        .await
        .map_err(|e| anyhow::anyhow!("Error getting current temperature setpoints: {:?}", e))?;

    let mut plates = Vec::with_capacity(filter_files.len());
    for fdf in filter_files {
        plates.push(
            con.get_filterdata_one(fdf, run.clone())
                .await
                .map_err(|error| {
                    anyhow::anyhow!("Error getting filter data for {fdf:?}: {error}")
                })?,
        );
    }

    collection_points(
        &plates,
        run.as_deref(),
        plate_setup,
        &setpoints.0,
        timestamp,
        machine_name,
    )
}
