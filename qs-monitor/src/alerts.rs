//! Matrix notices about an instrument's Error state and about lost
//! connections, and the `connected` series.

use crate::Connectivity;
use crate::config::GlobalConfig;
use crate::delivery::Delivery;
use crate::system_logs::SystemLogSettings;
use influxdb2::models::DataPoint;
use log::{info, warn};
use tokio::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

/// How often a connected instrument's state is read, for the Error reminders
/// and the `run_state` series.
pub(crate) const STATE_CHECK_INTERVAL: Duration = Duration::from_secs(300);
/// How long after a Fatal error the state is read, and how many times it is
/// read again at that interval until the Error state is seen. The
/// instrument's handlers publish the error, abort any run, and only then
/// count the error, which is what puts the instrument in the Error state.
const FATAL_STATE_DELAY: Duration = Duration::from_secs(30);
const FATAL_STATE_CHECKS: u32 = 10;
const CONNECTION_CHECK_INTERVAL: Duration = Duration::from_secs(60);

/// Settings shared by every machine's tasks.
#[derive(Clone, Debug, Default)]
pub(crate) struct AlertSettings {
    pub(crate) error_reminder: Option<Duration>,
    pub(crate) disconnect_alert: Option<Duration>,
    pub(crate) system_logs: Option<SystemLogSettings>,
}

impl AlertSettings {
    pub(crate) fn new(global: Option<&GlobalConfig>) -> Self {
        Self {
            error_reminder: duration_setting(
                global.and_then(|global| global.error_reminder_hours),
                24.0,
                3600.0,
            ),
            disconnect_alert: duration_setting(
                global.and_then(|global| global.disconnect_alert_minutes),
                60.0,
                60.0,
            ),
            system_logs: global.and_then(|global| {
                Some(SystemLogSettings {
                    dir: global.system_log_dir.clone()?,
                    copies: global.system_log_copies.unwrap_or(20),
                })
            }),
        }
    }
}

/// A duration given in `unit` seconds, `default` if unset, and `None` if 0.
fn duration_setting(value: Option<f64>, default: f64, unit: f64) -> Option<Duration> {
    let value = value.unwrap_or(default);
    (value > 0.0).then(|| Duration::from_secs_f64(value * unit))
}

/// Tracks whether people have been told that an instrument is in the Error
/// state. It is kept across reconnections, so that a reconnection does not
/// repeat the notice before the reminder is due.
#[derive(Debug, Default)]
pub(crate) struct ErrorWatch {
    pub(crate) settings: AlertSettings,
    notified_at: Option<Instant>,
    /// State reads left after a Fatal error before the Error state is seen.
    fatal_checks: u32,
}

impl ErrorWatch {
    pub(crate) fn new(settings: AlertSettings) -> Self {
        Self {
            settings,
            notified_at: None,
            fatal_checks: 0,
        }
    }

    /// Brings the next state read of `interval` forward after a Fatal error.
    pub(crate) fn fatal_error(&mut self, interval: &mut tokio::time::Interval) {
        self.fatal_checks = FATAL_STATE_CHECKS;
        interval.reset_after(FATAL_STATE_DELAY);
    }

    /// After a state read of `interval`, reads again soon if a Fatal error
    /// has not yet been followed by the Error state.
    pub(crate) fn state_read(&mut self, state: Option<&str>, interval: &mut tokio::time::Interval) {
        if state.is_some_and(|state| state.eq_ignore_ascii_case("Error")) {
            self.fatal_checks = 0;
        } else if self.fatal_checks > 0 {
            self.fatal_checks -= 1;
            if self.fatal_checks > 0 {
                interval.reset_after(FATAL_STATE_DELAY);
            }
        }
    }

    /// The message to send, if any, given the instrument state just read.
    pub(crate) fn observe(
        &mut self,
        machine: &str,
        state: Option<&str>,
        reminder: Option<Duration>,
        now: Instant,
    ) -> Option<String> {
        let state = state?;
        if !state.eq_ignore_ascii_case("Error") {
            self.notified_at = None;
            return None;
        }
        match self.notified_at {
            None => {
                self.notified_at = Some(now);
                Some(format!(
                    "{machine} is in the Error state, and will refuse runs until its InstrumentServer restarts."
                ))
            }
            Some(since) if reminder.is_some_and(|interval| now - since >= interval) => {
                self.notified_at = Some(now);
                Some(format!("{machine} is still in the Error state."))
            }
            Some(_) => None,
        }
    }

    /// Reads the state and sends any message.
    pub(crate) fn notify(&mut self, delivery: &Delivery, machine: &str, state: Option<&str>) {
        let reminder = self.settings.error_reminder;
        if let Some(message) = self.observe(machine, state, reminder, Instant::now()) {
            info!("{message}");
            let key = format!("error-state:{}", chrono::Utc::now().timestamp_millis());
            delivery.send_notice(machine, &key, &message);
        }
    }
}

/// Tracks how long a machine has been disconnected.
#[derive(Debug)]
struct ConnectionWatch {
    disconnected_since: Option<Instant>,
    alerted: bool,
}

impl ConnectionWatch {
    fn new(now: Instant) -> Self {
        Self {
            disconnected_since: Some(now),
            alerted: false,
        }
    }

    /// The message to send, if any, given whether the machine is connected.
    fn observe(
        &mut self,
        machine: &str,
        connected: bool,
        threshold: Duration,
        now: Instant,
    ) -> Option<String> {
        if connected {
            self.disconnected_since = None;
            return std::mem::take(&mut self.alerted)
                .then(|| format!("{machine} is connected again."));
        }
        let since = *self.disconnected_since.get_or_insert(now);
        let elapsed = now - since;
        (!self.alerted && elapsed >= threshold).then(|| {
            self.alerted = true;
            format!(
                "{machine} has been disconnected for {} min.",
                elapsed.as_secs() / 60
            )
        })
    }
}

/// Writes a `connected` point for the machine every minute, and sends a
/// Matrix message when it has been disconnected for longer than the alert
/// threshold, and again when it reconnects.
pub(crate) async fn run_connection_watch(
    machine: String,
    connectivity: Connectivity,
    delivery: Delivery,
    threshold: Option<Duration>,
    cancellation: CancellationToken,
) -> anyhow::Result<()> {
    let mut watch = ConnectionWatch::new(Instant::now());
    let mut interval = tokio::time::interval(CONNECTION_CHECK_INTERVAL);
    loop {
        tokio::select! {
            _ = cancellation.cancelled() => return Ok(()),
            _ = interval.tick() => {},
        }
        let connected = connectivity.get(&machine).is_some_and(|value| *value);
        let point = DataPoint::builder("connected")
            .tag("machine", machine.as_str())
            .field("connected", connected)
            .timestamp(chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default())
            .build();
        match point {
            Ok(point) => delivery.send_points(vec![point])?,
            Err(error) => warn!("Error building connected point: {error}"),
        }
        if let Some(threshold) = threshold
            && let Some(message) = watch.observe(&machine, connected, threshold, Instant::now())
        {
            info!("{message}");
            let key = format!("connection:{}", chrono::Utc::now().timestamp_millis());
            delivery.send_notice(&machine, &key, &message);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_state_is_announced_once_then_reminded() {
        let start = Instant::now();
        let day = Duration::from_secs(24 * 3600);
        let mut watch = ErrorWatch::default();
        assert_eq!(watch.observe("m", Some("Idle"), Some(day), start), None);
        assert!(
            watch
                .observe("m", Some("Error"), Some(day), start)
                .unwrap()
                .contains("is in the Error state")
        );
        assert_eq!(watch.observe("m", None, Some(day), start + day), None);
        assert_eq!(
            watch.observe("m", Some("Error"), Some(day), start + day / 2),
            None
        );
        assert_eq!(
            watch
                .observe("m", Some("Error"), Some(day), start + day)
                .as_deref(),
            Some("m is still in the Error state.")
        );
        assert_eq!(
            watch.observe("m", Some("Error"), None, start + 3 * day),
            None
        );
        assert_eq!(
            watch.observe("m", Some("Idle"), Some(day), start + 3 * day),
            None
        );
        assert!(
            watch
                .observe("m", Some("Error"), Some(day), start + 3 * day)
                .is_some()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn state_is_read_again_after_a_fatal_error_until_error_is_seen() {
        let mut interval =
            tokio::time::interval_at(Instant::now() + STATE_CHECK_INTERVAL, STATE_CHECK_INTERVAL);
        let mut watch = ErrorWatch::default();
        watch.fatal_error(&mut interval);
        let started = Instant::now();
        interval.tick().await;
        assert_eq!(started.elapsed(), FATAL_STATE_DELAY);
        watch.state_read(Some("Running"), &mut interval);
        interval.tick().await;
        assert_eq!(started.elapsed(), 2 * FATAL_STATE_DELAY);
        watch.state_read(Some("Error"), &mut interval);
        assert_eq!(watch.fatal_checks, 0);
        interval.tick().await;
        assert_eq!(
            started.elapsed(),
            2 * FATAL_STATE_DELAY + STATE_CHECK_INTERVAL
        );

        watch.fatal_error(&mut interval);
        for _ in 0..FATAL_STATE_CHECKS {
            watch.state_read(Some("Idle"), &mut interval);
        }
        assert_eq!(watch.fatal_checks, 0);
    }

    #[test]
    fn disconnection_is_announced_after_the_threshold_and_on_reconnection() {
        let start = Instant::now();
        let hour = Duration::from_secs(3600);
        let mut watch = ConnectionWatch::new(start);
        assert_eq!(watch.observe("m", false, hour, start + hour / 2), None);
        assert_eq!(
            watch.observe("m", false, hour, start + hour).as_deref(),
            Some("m has been disconnected for 60 min.")
        );
        assert_eq!(watch.observe("m", false, hour, start + 2 * hour), None);
        assert_eq!(
            watch.observe("m", true, hour, start + 2 * hour).as_deref(),
            Some("m is connected again.")
        );
        assert_eq!(watch.observe("m", true, hour, start + 3 * hour), None);
        assert_eq!(watch.observe("m", false, hour, start + 3 * hour), None);
        assert_eq!(watch.observe("m", true, hour, start + 3 * hour), None);
    }
}
