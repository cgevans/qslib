use crate::Connectivity;
use crate::delivery::Delivery;
use crate::systemd;
use anyhow::Result;
use log::{debug, error, info, warn};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use tokio::time::Duration;
use tokio_util::sync::CancellationToken;

pub(crate) fn unix_now() -> i64 {
    chrono::Utc::now().timestamp()
}

pub(crate) async fn run_status_worker(
    delivery: Delivery,
    connectivity: Connectivity,
    heartbeat: Arc<AtomicI64>,
    cancellation: CancellationToken,
) -> Result<()> {
    let interval = systemd::watchdog_interval().unwrap_or(Duration::from_secs(10));
    let mut ticker = tokio::time::interval(interval);
    let mut last_warning = 0_i64;
    let mut last_dropped = 0_u64;
    loop {
        tokio::select! {
            _ = cancellation.cancelled() => return Ok(()),
            _ = ticker.tick() => {}
        }
        heartbeat.store(unix_now(), Ordering::Relaxed);
        let stats: Vec<_> = delivery.outboxes().collect();
        let pending: usize = stats.iter().map(|stats| stats.pending).sum();
        let oldest = stats
            .iter()
            .filter_map(|stats| stats.oldest_pending_seconds)
            .max();
        let dropped: u64 = stats.iter().map(|stats| stats.dropped).sum();
        let machines_total = connectivity.len();
        let machines_connected = connectivity.iter().filter(|entry| *entry.value()).count();
        let status = format!(
            "machines_connected={machines_connected}/{machines_total} pending={pending} oldest_pending_seconds={} dropped={dropped}",
            oldest.map_or_else(|| "none".into(), |value| value.to_string()),
        );
        info!(target: "queue_status", "{status}");
        if let Err(error) = systemd::notify(&format!("STATUS={status}")) {
            debug!("systemd notification failed: {error}");
        }
        if dropped > last_dropped {
            error!(
                target: "queue_status",
                "delivery queue full: dropped {} entries since the last report",
                dropped - last_dropped
            );
            last_dropped = dropped;
        }
        let now = unix_now();
        if oldest.is_some_and(|age| age > 300) && now.saturating_sub(last_warning) >= 60 {
            warn!(target: "queue_status", "delivery backlog requires attention: {status}");
            last_warning = now;
        }
    }
}

pub(crate) async fn run_watchdog_worker(
    heartbeat: Arc<AtomicI64>,
    cancellation: CancellationToken,
) -> Result<()> {
    let Some(interval) = systemd::watchdog_interval() else {
        cancellation.cancelled().await;
        return Ok(());
    };
    // The status worker updates the heartbeat, so a stalled runtime withholds
    // the watchdog notification.
    let freshness_seconds = (interval * 3).max(Duration::from_secs(30)).as_secs() as i64;
    let mut ticker = tokio::time::interval(interval);
    loop {
        tokio::select! {
            _ = cancellation.cancelled() => return Ok(()),
            _ = ticker.tick() => {
                let age = unix_now().saturating_sub(heartbeat.load(Ordering::Relaxed));
                if age > freshness_seconds {
                    warn!(
                        "withholding systemd watchdog notification: status heartbeat is {age}s old"
                    );
                    continue;
                }
                if let Err(error) = systemd::notify("WATCHDOG=1") {
                    debug!("systemd watchdog notification failed: {error}");
                }
            }
        }
    }
}
