// Raised for trait-solver recursion when proving `Send` of matrix-sdk's deeply
// nested async sync() future passed to tokio::spawn. See rust-lang/rust#152942.
#![recursion_limit = "512"]

use anyhow::Result;
use clap::Parser;
use dashmap::DashMap;
use env_logger::Env;
use log::{error, info, warn};
use qslib::com::QSConnection;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicI64;
use tokio::task::JoinSet;
use tokio::time::Duration;
use tokio_util::sync::CancellationToken;

mod alerts;
mod config;
mod convert;
mod delivery;
mod direct;
mod line_protocol;
mod matrix;
mod server;
mod server_management;
mod state;
mod status;
mod system_logs;
mod systemd;
mod tiff_capture;

pub(crate) use config::MachineConfig;
use delivery::Delivery;
use status::unix_now;

/// Direct connections that Matrix commands can use, by machine name.
pub(crate) type Connections = Arc<DashMap<String, (Arc<QSConnection>, MachineConfig)>>;
/// Whether each machine is currently connected, by machine name.
pub(crate) type Connectivity = Arc<DashMap<String, bool>>;

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    #[arg(short, long, default_value = "config.toml")]
    config: PathBuf,

    #[arg(short, long, default_value = "info")]
    #[arg(value_enum)]
    log_level: log::LevelFilter,

    /// Validate configuration and exit.
    #[arg(long)]
    check_config: bool,
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut signal) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            signal.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();

    env_logger::Builder::from_env(Env::default().default_filter_or(args.log_level.as_str())).init();

    let config = config::load_config(args.config)?;
    config::validate_config(&config)?;
    if args.check_config {
        println!("configuration is valid");
        return Ok(());
    }

    let ingestion_cancellation = CancellationToken::new();
    let delivery_cancellation = CancellationToken::new();
    let mut essential_tasks = JoinSet::<Result<()>>::new();

    let matrix_room = config
        .matrix
        .as_ref()
        .and_then(|matrix| matrix.rooms.first())
        .cloned();
    let delivery = Delivery::new(config.influxdb.is_some(), matrix_room);

    if let (Some(influx_config), Some(outbox)) = (config.influxdb.clone(), &delivery.influx) {
        essential_tasks.spawn(delivery::run_influx_worker(
            outbox.clone(),
            influx_config,
            delivery_cancellation.clone(),
        ));
    }

    let connections: Connections = Arc::new(DashMap::new());
    let connectivity: Connectivity = Arc::new(DashMap::new());
    let alert_settings = alerts::AlertSettings::new(config.global.as_ref());

    let mut server_management_tasks = Vec::new();
    for machine_config in config.machines.iter().cloned() {
        connectivity.insert(machine_config.name.clone(), false);
        if machine_config.server_management.is_some() {
            server_management_tasks.push(essential_tasks.spawn(server_management::run(
                machine_config.clone(),
                ingestion_cancellation.clone(),
            )));
        }
        if let Some(capture_root) = machine_config.tiff_capture_dir.clone() {
            essential_tasks.spawn(tiff_capture::supervise_tiff_capture(
                machine_config.host.clone(),
                capture_root,
                machine_config.name.clone(),
                machine_config.tiff_capture_group.clone(),
                machine_config.server_client().map(Arc::new),
                ingestion_cancellation.clone(),
            ));
        }
        essential_tasks.spawn(alerts::run_connection_watch(
            machine_config.name.clone(),
            connectivity.clone(),
            delivery.clone(),
            alert_settings.disconnect_alert,
            ingestion_cancellation.clone(),
        ));
        essential_tasks.spawn(machine_supervisor(
            machine_config,
            connections.clone(),
            delivery.clone(),
            connectivity.clone(),
            alert_settings.clone(),
            ingestion_cancellation.clone(),
        ));
    }

    if let (Some(matrix_config), Some((_, outbox))) = (config.matrix.clone(), &delivery.matrix) {
        let machines = config.machines.clone();
        let outbox = outbox.clone();
        let connections = connections.clone();
        let cancellation = delivery_cancellation.clone();
        essential_tasks.spawn(async move {
            let mut backoff = Backoff::default();
            loop {
                if cancellation.is_cancelled() {
                    return Ok(());
                }
                let started = tokio::time::Instant::now();
                let result = matrix::setup_matrix(
                    &matrix_config,
                    connections.clone(),
                    machines.clone(),
                    outbox.clone(),
                    cancellation.clone(),
                )
                .await;
                let delay = backoff.after_session(started.elapsed());
                match result {
                    Ok(()) => warn!("Matrix connection ended, attempting to reconnect"),
                    Err(e) => error!(
                        "Error setting up Matrix: {}, retrying in {} seconds",
                        e,
                        delay.as_secs()
                    ),
                }
                tokio::select! {
                    _ = cancellation.cancelled() => return Ok(()),
                    _ = tokio::time::sleep(delay) => {},
                }
            }
        });
    }
    let status_heartbeat = Arc::new(AtomicI64::new(unix_now()));
    essential_tasks.spawn(status::run_status_worker(
        delivery.clone(),
        connectivity,
        status_heartbeat.clone(),
        delivery_cancellation.clone(),
    ));
    essential_tasks.spawn(status::run_watchdog_worker(
        status_heartbeat,
        delivery_cancellation.clone(),
    ));

    systemd::notify("READY=1\nSTATUS=ready")?;

    let fatal_error = tokio::select! {
        _ = shutdown_signal() => {
            info!("shutdown signal received");
            None
        },
        result = essential_tasks.join_next() => {
            Some(anyhow::anyhow!("essential task stopped unexpectedly: {:?}", result))
        }
    };

    let _ = systemd::notify("STOPPING=1\nSTATUS=stopping ingestion and draining deliveries");
    ingestion_cancellation.cancel();
    let capture_deadline =
        tokio::time::Instant::now() + tiff_capture::SHUTDOWN_CAPTURE_GRACE + Duration::from_secs(2);
    let drain_seconds = config
        .global
        .as_ref()
        .and_then(|global| global.shutdown_drain_seconds)
        .unwrap_or(20)
        .min(20);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(drain_seconds);
    while delivery.pending() > 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let undelivered = delivery.pending();
    if undelivered > 0 {
        warn!("shutting down with {undelivered} undelivered entries");
    }
    delivery_cancellation.cancel();
    for task in &server_management_tasks {
        task.abort();
    }
    // TIFF captures in progress are given their grace period to finish.
    let _ = tokio::time::timeout_at(capture_deadline, async {
        while essential_tasks.join_next().await.is_some() {}
    })
    .await;
    essential_tasks.abort_all();
    while essential_tasks.join_next().await.is_some() {}

    match fatal_error {
        None => Ok(()),
        Some(error) => Err(error),
    }
}

/// Reconnection delay that doubles after each session up to five minutes, and
/// starts again from one second after a session that lasted a minute.
struct Backoff {
    secs: u64,
}

impl Default for Backoff {
    fn default() -> Self {
        Self { secs: 1 }
    }
}

impl Backoff {
    fn after_session(&mut self, lasted: Duration) -> Duration {
        if lasted >= Duration::from_secs(60) {
            self.secs = 1;
        }
        let delay = Duration::from_secs(self.secs);
        self.secs = (self.secs * 2).min(300);
        delay
    }
}

async fn machine_supervisor(
    config: MachineConfig,
    connections: Connections,
    delivery: Delivery,
    connectivity: Connectivity,
    alert_settings: alerts::AlertSettings,
    cancellation: CancellationToken,
) -> Result<()> {
    let mut backoff_secs = 1_u64;
    let mut position = server::StreamPosition::default();
    let mut error_watch = alerts::ErrorWatch::new(alert_settings);
    loop {
        let started = tokio::time::Instant::now();
        let cursor_before = position.cursor().map(str::to_owned);
        if cancellation.is_cancelled() {
            return Ok(());
        }
        let result = match config.server_client() {
            Some(server) => {
                server::run_server_session(
                    server,
                    &config,
                    &mut position,
                    &delivery,
                    &connectivity,
                    &mut error_watch,
                    &cancellation,
                )
                .await
            }
            None => {
                direct::run_direct_session(
                    &config,
                    &connections,
                    &delivery,
                    &connectivity,
                    &mut error_watch,
                    &cancellation,
                )
                .await
            }
        };
        if cancellation.is_cancelled() {
            return Ok(());
        }
        // A session that fails soon after connecting without getting further
        // through the event stream, such as one stuck on the same event, keeps
        // backing off.
        let connected = connectivity.insert(config.name.clone(), false) == Some(true);
        let progressed = position.cursor() != cursor_before.as_deref();
        if connected && (progressed || started.elapsed() >= Duration::from_secs(60)) {
            backoff_secs = 1;
        }
        match result {
            Ok(()) => warn!("Connection to {} ended", config.name),
            Err(error) => warn!(
                "Logging from {} failed: {error:#}; retrying in {backoff_secs} seconds",
                config.name
            ),
        }
        tokio::select! {
            _ = cancellation.cancelled() => return Ok(()),
            _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {},
        }
        backoff_secs = (backoff_secs * 2).min(300);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_resets_after_a_session_that_lasted() {
        let mut backoff = Backoff::default();
        let short = Duration::from_secs(5);
        let delays: Vec<_> = (0..10)
            .map(|_| backoff.after_session(short).as_secs())
            .collect();
        assert_eq!(delays, [1, 2, 4, 8, 16, 32, 64, 128, 256, 300]);
        assert_eq!(
            backoff.after_session(Duration::from_secs(3600)).as_secs(),
            1
        );
        assert_eq!(backoff.after_session(short).as_secs(), 2);
    }
}
