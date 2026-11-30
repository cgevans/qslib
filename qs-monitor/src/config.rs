use crate::{matrix, server_management};
use anyhow::{Context, Result};
use qslib::com::{ConnectionError, ConnectionType, QSConnection};
use qslib::server_client::ServerClient;
use serde::Deserialize;
use std::collections::HashSet;
use std::path::PathBuf;
use std::time::Duration;

#[derive(Debug, Deserialize)]
pub(crate) struct Config {
    pub(crate) global: Option<GlobalConfig>,
    pub(crate) machines: Vec<MachineConfig>,
    pub(crate) matrix: Option<matrix::MatrixSettings>,
    pub(crate) influxdb: Option<InfluxDBConfig>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct GlobalConfig {
    pub(crate) shutdown_drain_seconds: Option<u64>,
    /// Hours between Matrix reminders while an instrument stays in the Error
    /// state (default 24); 0 sends none.
    pub(crate) error_reminder_hours: Option<f64>,
    /// Minutes a machine may stay disconnected before a Matrix message
    /// (default 60); 0 sends none.
    pub(crate) disconnect_alert_minutes: Option<f64>,
    /// Directory for copies of each instrument's kernel log and logcat,
    /// taken when it reports a Fatal error. Omit to take none.
    pub(crate) system_log_dir: Option<PathBuf>,
    /// Copies kept for each machine (default 20); older ones are removed.
    pub(crate) system_log_copies: Option<usize>,
}

#[derive(Debug, Deserialize, Clone)]
pub(crate) struct MachineConfig {
    pub(crate) name: String,
    pub(crate) host: String,
    /// qslib-server port; omit for direct SCPI subscriptions.
    #[serde(default, alias = "agent_port")]
    pub(crate) server_port: Option<u16>,
    /// qslib-server token; omit for anonymous Observer access.
    pub(crate) server_token: Option<String>,
    /// Opt-in desired-state management for the on-instrument qslib-server.
    pub(crate) server_management: Option<server_management::ServerManagementConfig>,
    /// If set, capture transient TIFFs announced by the instrument under this
    /// local directory, preserving the experiment's EDS directory layout.
    pub(crate) tiff_capture_dir: Option<PathBuf>,
    /// Group assigned to the provisioned setgid capture tree. The monitor
    /// writes TIFFs and manifests group-readable; an administrator must ensure
    /// the configured capture root has this group before starting the service.
    pub(crate) tiff_capture_group: Option<String>,
}

impl MachineConfig {
    /// The machine's qslib-server, or `None` for direct SCPI mode.
    pub(crate) fn server_client(&self) -> Option<ServerClient> {
        let port = self.server_port.filter(|port| *port != 0)?;
        Some(ServerClient::new(
            &self.host,
            port,
            self.server_token.clone(),
        ))
    }
}

/// Opens an SCPI connection to the instrument itself.
pub(crate) async fn connect_direct(host: &str) -> Result<QSConnection, ConnectionError> {
    QSConnection::connect_with_timeout(host, 7443, ConnectionType::SSL, Duration::from_secs(10))
        .await
}

#[derive(Debug, Deserialize, Clone)]
pub(crate) struct InfluxDBConfig {
    pub(crate) url: String,
    pub(crate) org: String,
    pub(crate) bucket: String,
    pub(crate) token: String,
    pub(crate) batch_size: Option<usize>,
    pub(crate) flush_interval_ms: Option<u64>,
}

pub(crate) fn load_config(path: PathBuf) -> Result<Config> {
    let settings = config::Config::builder()
        .add_source(config::File::from(path))
        .build()?;

    Ok(settings.try_deserialize()?)
}

pub(crate) fn validate_config(config: &Config) -> Result<()> {
    if config.machines.is_empty() {
        anyhow::bail!("configuration must contain at least one machine");
    }
    let mut names = HashSet::new();
    let mut capture_dirs = HashSet::new();
    for machine in &config.machines {
        if machine.name.trim().is_empty() || machine.host.trim().is_empty() {
            anyhow::bail!("machine name and host must not be empty");
        }
        if machine
            .tiff_capture_group
            .as_ref()
            .is_some_and(|group| group.trim().is_empty())
        {
            anyhow::bail!("machine {:?} has an empty tiff_capture_group", machine.name);
        }
        if machine.tiff_capture_group.is_some() && machine.tiff_capture_dir.is_none() {
            anyhow::bail!(
                "machine {:?} sets tiff_capture_group without tiff_capture_dir",
                machine.name
            );
        }
        if let Some(capture_dir) = &machine.tiff_capture_dir
            && !capture_dirs.insert(capture_dir.clone())
        {
            // Identical run names on two machines would silently collide.
            anyhow::bail!(
                "machine {:?} reuses tiff_capture_dir {}; each machine needs a distinct capture root",
                machine.name,
                capture_dir.display()
            );
        }
        if let Some(management) = &machine.server_management {
            management.validate(machine).with_context(|| {
                format!(
                    "invalid server management configuration for {}",
                    machine.name
                )
            })?;
        }
        if !names.insert(&machine.name) {
            anyhow::bail!("duplicate machine name {:?}", machine.name);
        }
    }
    if let Some(global) = &config.global {
        for (name, value) in [
            ("error_reminder_hours", global.error_reminder_hours),
            ("disconnect_alert_minutes", global.disconnect_alert_minutes),
        ] {
            if value.is_some_and(|value| !value.is_finite() || value < 0.0 || value > 1e6) {
                anyhow::bail!("global.{name} must be a number from 0 to 1000000");
            }
        }
        if global.system_log_copies == Some(0) {
            anyhow::bail!("global.system_log_copies must be greater than zero");
        }
        if global.system_log_copies.is_some() && global.system_log_dir.is_none() {
            anyhow::bail!("global.system_log_copies is set without global.system_log_dir");
        }
    }
    if let Some(influx) = &config.influxdb {
        if influx.batch_size == Some(0) {
            anyhow::bail!("influxdb.batch_size must be greater than zero");
        }
        if [&influx.url, &influx.org, &influx.bucket, &influx.token]
            .iter()
            .any(|value| value.trim().is_empty())
        {
            anyhow::bail!("InfluxDB url, org, bucket, and token must not be empty");
        }
    }
    if let Some(matrix) = &config.matrix {
        if matrix.rooms.is_empty() {
            anyhow::bail!("matrix.rooms must contain at least one room");
        }
        if [&matrix.host, &matrix.user, &matrix.password]
            .iter()
            .any(|value| value.trim().is_empty())
        {
            anyhow::bail!("Matrix host, user, and password must not be empty");
        }
        if matrix.session_file.as_os_str().is_empty() {
            anyhow::bail!("matrix.session_file must not be empty");
        }
        if matrix
            .allowed_users
            .iter()
            .any(|user| user.trim().is_empty())
        {
            anyhow::bail!("matrix.allowed_users must not contain empty values");
        }
        if matrix.allow_raw_commands && (!matrix.allow_commands || !matrix.allow_control) {
            anyhow::bail!("matrix.allow_raw_commands requires allow_commands and allow_control");
        }
        // Room membership can stand in for a sender allowlist on commands, but
        // to-device verification requests are not room-scoped: with an empty
        // allowlist anyone on the federation could initiate verification.
        if matrix.allow_verification && matrix.allowed_users.is_empty() {
            anyhow::bail!(
                "matrix.allow_verification requires at least one entry in matrix.allowed_users"
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn server_port_selects_the_transport() {
        let mut config = MachineConfig {
            name: "qpcr-example".to_string(),
            host: "instrument.example".to_string(),
            server_port: None,
            server_token: Some("token".to_string()),
            server_management: None,
            tiff_capture_dir: None,
            tiff_capture_group: None,
        };
        assert!(config.server_client().is_none());

        config.server_port = Some(0);
        assert!(config.server_client().is_none());

        config.server_port = Some(7500);
        let server = config
            .server_client()
            .expect("nonzero port selects server mode");
        assert_eq!(server.base_url(), "http://instrument.example:7500");
    }

    #[test]
    fn tiff_capture_subscription_is_opt_in_per_machine() {
        let disabled: MachineConfig = serde_json::from_value(serde_json::json!({
            "name": "without-capture",
            "host": "instrument"
        }))
        .unwrap();
        assert!(disabled.tiff_capture_dir.is_none());

        let enabled: MachineConfig = serde_json::from_value(serde_json::json!({
            "name": "with-capture",
            "host": "instrument",
            "tiff_capture_dir": "/var/lib/qs-monitor/captures",
            "tiff_capture_group": "users"
        }))
        .unwrap();
        assert_eq!(
            enabled.tiff_capture_dir,
            Some(PathBuf::from("/var/lib/qs-monitor/captures"))
        );
        assert_eq!(enabled.tiff_capture_group.as_deref(), Some("users"));
    }

    #[test]
    fn machines_may_not_share_a_tiff_capture_dir() {
        let config: Config = serde_json::from_value(serde_json::json!({
            "machines": [
                {"name": "a", "host": "a", "tiff_capture_dir": "/var/lib/qs-monitor/captures"},
                {"name": "b", "host": "b", "tiff_capture_dir": "/var/lib/qs-monitor/captures"}
            ]
        }))
        .unwrap();
        let error = validate_config(&config).unwrap_err().to_string();
        assert!(error.contains("distinct capture root"), "{error}");

        let distinct: Config = serde_json::from_value(serde_json::json!({
            "machines": [
                {"name": "a", "host": "a", "tiff_capture_dir": "/var/lib/qs-monitor/captures/a"},
                {"name": "b", "host": "b", "tiff_capture_dir": "/var/lib/qs-monitor/captures/b"}
            ]
        }))
        .unwrap();
        validate_config(&distinct).unwrap();
    }

    #[test]
    fn verification_requires_a_sender_allowlist() {
        let matrix = |allow_verification: bool, allowed_users: serde_json::Value| {
            serde_json::json!({
                "machines": [{"name": "a", "host": "a"}],
                "matrix": {
                    "password": "secret",
                    "user": "qsbot",
                    "host": "https://matrix.example",
                    "rooms": ["!room:matrix.example"],
                    "allowed_users": allowed_users,
                    "session_file": "/var/lib/qs-monitor/matrix_session.json",
                    "allow_verification": allow_verification,
                    "allow_commands": true,
                    "allow_control": false
                }
            })
        };

        // Room-only command authorization stays valid...
        let room_only: Config =
            serde_json::from_value(matrix(false, serde_json::json!([]))).unwrap();
        validate_config(&room_only).unwrap();

        // ...but verification is to-device, not room-scoped, so it needs an
        // explicit allowlist.
        let open_verification: Config =
            serde_json::from_value(matrix(true, serde_json::json!([]))).unwrap();
        let error = validate_config(&open_verification).unwrap_err().to_string();
        assert!(error.contains("allow_verification"), "{error}");

        let allowlisted: Config = serde_json::from_value(matrix(
            true,
            serde_json::json!(["@operator:matrix.example"]),
        ))
        .unwrap();
        validate_config(&allowlisted).unwrap();
    }
}
