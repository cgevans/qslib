//! Desired-state supervision for the on-instrument qslib-server.
//!
//! The instrument does not have to be modified to start qslib-server at boot.
//! Instead, qs-monitor periodically checks the externally reachable service and
//! uses a separate Controller SCPI connection to install and launch the paired
//! ARM binary whenever the service is absent or stale.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result, anyhow, bail};
use log::{debug, info, warn};
use qslib::com::QSConnection;
use qslib::commands::AccessLevel;
use qslib::server_api::{CapabilitiesDto, HealthDto};
use qslib::server_deployment::{
    DeployOutcome, ServerDeployment, TRANSFER_CHECK_ROOT, deployment_id, exec_and_read_check,
    probe_health, sha256_hex, shell_quote, validate_health_identity, validate_remote_path,
    validate_remote_value,
};
use serde::Deserialize;
use tokio_util::sync::CancellationToken;

use crate::MachineConfig;
use crate::config::connect_direct;

const START_TIMEOUT: Duration = Duration::from_secs(20);
const MAX_RECONCILE_BACKOFF: Duration = Duration::from_secs(3600);

#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub(crate) struct ServerManagementConfig {
    /// Host-side static ARMv7 qslib-server binary to install.
    pub(crate) binary: PathBuf,
    /// Persistent instrument path for the executable.
    #[serde(default = "default_remote_path")]
    pub(crate) remote_path: String,
    /// Base used for qslib-server's named file contexts.
    #[serde(default = "default_file_root")]
    pub(crate) file_root: String,
    /// Instrument interface from which to discover the private bind address.
    #[serde(default = "default_interface")]
    pub(crate) interface: String,
    /// Explicit instrument-side bind IP, bypassing interface discovery.
    pub(crate) listen_address: Option<IpAddr>,
    /// Reconciliation interval. The first reconciliation happens immediately.
    #[serde(default = "default_check_interval_seconds")]
    pub(crate) check_interval_seconds: u64,
    /// Permit a routine binary update while an experiment is active.
    #[serde(default)]
    pub(crate) update_while_running: bool,
    /// InstrumentServer password, if Controller access is password-gated.
    pub(crate) scpi_password: Option<String>,
}

fn default_remote_path() -> String {
    "/data/qslib-server".to_string()
}

fn default_file_root() -> String {
    "/data/vendor/IS".to_string()
}

fn default_interface() -> String {
    "eth0".to_string()
}

fn default_check_interval_seconds() -> u64 {
    60
}

impl ServerManagementConfig {
    pub(crate) fn validate(&self, machine: &MachineConfig) -> Result<()> {
        if !self.binary.is_absolute() || self.binary.as_os_str().is_empty() {
            bail!("server_management.binary must be an absolute host path");
        }
        if machine.server_port.is_none_or(|port| port == 0) {
            bail!("server_management requires a non-zero server_port");
        }
        if self.check_interval_seconds == 0 {
            bail!("server_management.check_interval_seconds must be non-zero");
        }
        validate_remote_path("server_management.remote_path", &self.remote_path, false)?;
        validate_remote_path("server_management.file_root", &self.file_root, true)?;
        validate_remote_value("server_management.interface", &self.interface)?;
        if self.interface.len() > 64 || self.interface.contains('/') {
            bail!("server_management.interface must be an interface name");
        }
        if matches!(self.listen_address, Some(IpAddr::V6(_))) {
            bail!("server_management.listen_address must be IPv4");
        }
        if let Some(token) = &machine.server_token
            && (token.is_empty()
                || token.len() > 4096
                || token.chars().any(char::is_whitespace)
                || token.chars().any(char::is_control))
        {
            bail!("server_token must be non-empty and contain no whitespace");
        }
        if let Some(password) = &self.scpi_password
            && (password.is_empty()
                || password.len() > 4096
                || password.chars().any(char::is_control))
        {
            bail!("server_management.scpi_password must be non-empty printable text");
        }
        Ok(())
    }
}

/// Keep one machine's qslib-server converged on the configured binary.
pub(crate) async fn run(machine: MachineConfig, cancellation: CancellationToken) -> Result<()> {
    let management = machine
        .server_management
        .as_ref()
        .expect("server management task requires configuration");
    let interval = Duration::from_secs(management.check_interval_seconds);
    let mut consecutive_failures = 0_u32;
    let mut desired = None;

    loop {
        match reconcile_once(&machine, &mut desired, &cancellation).await {
            Ok(ReconcileOutcome::Current) => {
                consecutive_failures = 0;
                debug!("qslib-server on {} is current", machine.name);
            }
            Ok(ReconcileOutcome::Installed) => {
                consecutive_failures = 0;
                info!("installed and started qslib-server on {}", machine.name);
            }
            Ok(ReconcileOutcome::Updated) => {
                consecutive_failures = 0;
                info!("updated and restarted qslib-server on {}", machine.name);
            }
            Ok(ReconcileOutcome::UpdateDeferred) => {
                consecutive_failures = 0;
                info!(
                    "qslib-server update on {} is deferred until its run is idle",
                    machine.name
                );
            }
            Ok(ReconcileOutcome::ShutdownPending) => {
                debug!(
                    "skipping qslib-server deployment on {} during shutdown",
                    machine.name
                );
            }
            Err(error) => {
                consecutive_failures = consecutive_failures.saturating_add(1);
                warn!(
                    "could not reconcile qslib-server on {}: {error:#}",
                    machine.name
                );
            }
        }
        // Repeated deployment failures re-upload the binary to instrument
        // flash, so back off instead of retrying at the full rate forever.
        let delay = reconcile_delay(interval, consecutive_failures);
        tokio::select! {
            _ = cancellation.cancelled() => return Ok(()),
            _ = tokio::time::sleep(delay) => {},
        }
    }
}

fn reconcile_delay(interval: Duration, consecutive_failures: u32) -> Duration {
    if consecutive_failures <= 1 {
        return interval;
    }
    let doublings = (consecutive_failures - 1).min(16);
    interval
        .saturating_mul(1_u32 << doublings.min(31))
        .min(MAX_RECONCILE_BACKOFF)
        .max(interval)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReconcileOutcome {
    Current,
    Installed,
    Updated,
    UpdateDeferred,
    /// Shutdown began before deployment work started; do not open a
    /// transaction that the impending task abort would strand mid-flight.
    ShutdownPending,
}

struct DesiredServer {
    binary: Vec<u8>,
    sha256: String,
    /// Modification time and length of the file when it was read.
    file_stamp: (SystemTime, u64),
}

impl DesiredServer {
    async fn load(path: &Path, file_stamp: (SystemTime, u64)) -> Result<Self> {
        let binary = tokio::fs::read(path)
            .await
            .with_context(|| format!("reading desired qslib-server binary {}", path.display()))?;
        if !binary.starts_with(b"\x7fELF") {
            bail!("desired qslib-server binary {} is not ELF", path.display());
        }
        let sha256 = sha256_hex(&binary);
        Ok(Self {
            binary,
            sha256,
            file_stamp,
        })
    }

    /// Return the cached binary, reading and hashing it again only if the
    /// file's modification time or length has changed.
    async fn load_if_changed<'a>(cached: &'a mut Option<Self>, path: &Path) -> Result<&'a Self> {
        let metadata = tokio::fs::metadata(path)
            .await
            .with_context(|| format!("reading desired qslib-server binary {}", path.display()))?;
        let file_stamp = (
            metadata
                .modified()
                .with_context(|| format!("reading modification time of {}", path.display()))?,
            metadata.len(),
        );
        let desired = match cached.take() {
            Some(desired) if desired.file_stamp == file_stamp => desired,
            _ => Self::load(path, file_stamp).await?,
        };
        Ok(cached.insert(desired))
    }
}

async fn reconcile_once(
    machine: &MachineConfig,
    desired: &mut Option<DesiredServer>,
    cancellation: &CancellationToken,
) -> Result<ReconcileOutcome> {
    let management = machine
        .server_management
        .as_ref()
        .ok_or_else(|| anyhow!("server management is not configured"))?;
    management.validate(machine)?;
    let desired = DesiredServer::load_if_changed(desired, &management.binary).await?;
    let (Some(client), Some(port)) = (machine.server_client(), machine.server_port) else {
        bail!("server management requires a non-zero server port");
    };

    if let Some(health) = probe_health(&client).await? {
        validate_health(&health)?;
        if health.executable_sha256 == desired.sha256 {
            // A matching process is not sufficient if the configured token or
            // API is unusable. An authorization failure means the managed auth
            // state is stale and is repaired through the same safe replacement
            // path; other policy and protocol errors remain fail-closed.
            match client.capabilities::<CapabilitiesDto>().await {
                Ok(_) => return Ok(ReconcileOutcome::Current),
                Err(error) if error.is_authorization_failure() => {
                    info!(
                        "qslib-server authentication on {} is stale; reconciling it",
                        machine.name
                    );
                }
                Err(error) => return Err(error.into()),
            }
        }

        if cancellation.is_cancelled() {
            return Ok(ReconcileOutcome::ShutdownPending);
        }
        let connection = connect_scpi(machine).await?;
        connection.set_access_level(AccessLevel::Observer).await?;
        let result = async {
            if !management.update_while_running
                && connection.get_current_run_name().await?.is_some()
            {
                return Ok(ReconcileOutcome::UpdateDeferred);
            }
            elevate(&connection, management.scpi_password.as_deref()).await?;
            let listen = resolve_listen(&connection, management, port).await?;
            deployment(machine, management, listen)
                .install_and_launch(
                    &connection,
                    &client,
                    &desired.binary,
                    &desired.sha256,
                    Some(&health),
                )
                .await?;
            Ok(ReconcileOutcome::Updated)
        }
        .await;
        restore_observer_and_close(connection).await;
        return result;
    }

    if cancellation.is_cancelled() {
        return Ok(ReconcileOutcome::ShutdownPending);
    }
    let connection = connect_scpi(machine).await?;
    let result = async {
        elevate(&connection, management.scpi_password.as_deref()).await?;
        let listen = resolve_listen(&connection, management, port).await?;
        let outcome = deployment(machine, management, listen)
            .install_and_launch(&connection, &client, &desired.binary, &desired.sha256, None)
            .await?;
        if outcome == DeployOutcome::AlreadyRunning {
            info!(
                "a ready qslib-server appeared on {} before deployment began; leaving it",
                machine.name
            );
            return Ok(ReconcileOutcome::Current);
        }
        Ok(ReconcileOutcome::Installed)
    }
    .await;
    restore_observer_and_close(connection).await;
    result
}

async fn connect_scpi(machine: &MachineConfig) -> Result<QSConnection> {
    connect_direct(&machine.host)
        .await
        .context("opening qslib-server bootstrap SCPI connection")
}

async fn restore_observer_and_close(connection: QSConnection) {
    if let Err(error) = connection.set_access_level(AccessLevel::Observer).await {
        debug!("could not restore Observer after server reconciliation: {error}");
    }
    connection.close().await;
}

async fn elevate(connection: &QSConnection, password: Option<&str>) -> Result<()> {
    match password {
        Some(password) => {
            connection
                .authenticate_and_set_access_level(password, AccessLevel::Controller)
                .await?
        }
        None => connection.set_access_level(AccessLevel::Controller).await?,
    }
    Ok(())
}

fn validate_health(health: &HealthDto) -> Result<()> {
    validate_health_identity(health)?;
    if !health.ready {
        bail!("qslib-server answered /health but its managed SCPI connection is not ready");
    }
    Ok(())
}

async fn resolve_listen(
    connection: &QSConnection,
    management: &ServerManagementConfig,
    port: u16,
) -> Result<SocketAddr> {
    let ip = match management.listen_address {
        Some(ip) => ip,
        None => {
            let id = deployment_id();
            let check_name = format!(".qslib-monitor-ip-{id}");
            let check_path = format!("{TRANSFER_CHECK_ROOT}/{check_name}");
            let command = format!(
                "/system/bin/ip -o -4 addr show {} > {}",
                shell_quote(&management.interface),
                shell_quote(&check_path)
            );
            let output =
                exec_and_read_check(connection, &command, &check_name, &check_path).await?;
            let output = String::from_utf8_lossy(&output);
            IpAddr::V4(parse_interface_ipv4(&output).ok_or_else(|| {
                anyhow!(
                    "instrument interface {} has no IPv4 address",
                    management.interface
                )
            })?)
        }
    };
    Ok(SocketAddr::new(ip, port))
}

fn parse_interface_ipv4(output: &str) -> Option<Ipv4Addr> {
    let mut words = output.split_whitespace();
    while let Some(word) = words.next() {
        if word == "inet" {
            return words
                .next()
                .and_then(|cidr| cidr.split('/').next())
                .and_then(|ip| ip.parse().ok());
        }
    }
    None
}

fn deployment(
    machine: &MachineConfig,
    management: &ServerManagementConfig,
    listen: SocketAddr,
) -> ServerDeployment {
    ServerDeployment {
        remote_path: management.remote_path.clone(),
        file_root: management.file_root.clone(),
        listen,
        token: machine.server_token.clone(),
        token_name: "qs-monitor".to_string(),
        unauthenticated_observer: false,
        scpi_password: management.scpi_password.clone(),
        extra_args: Vec::new(),
        // Exactly one qs-monitor manages a machine, so an `active` lock under
        // this name can only be left over from a crashed or aborted
        // deployment.
        lock_owner: format!("qs-monitor {}", machine.name),
        reclaim_stale_lock: true,
        start_timeout: START_TIMEOUT,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_eth0_ipv4_output() {
        let output = "2: eth0    inet 169.254.217.190/16 brd 169.254.255.255 scope global eth0";
        assert_eq!(
            parse_interface_ipv4(output),
            Some(Ipv4Addr::new(169, 254, 217, 190))
        );
        assert_eq!(parse_interface_ipv4("2: eth0: <NO-CARRIER>"), None);
    }

    #[test]
    fn defaults_are_safe_and_updates_during_runs_are_off() {
        let config: ServerManagementConfig = serde_json::from_value(serde_json::json!({
            "binary": "/opt/qs-monitor/current/qslib-server-armv7"
        }))
        .unwrap();
        assert_eq!(config.remote_path, "/data/qslib-server");
        assert_eq!(config.file_root, "/data/vendor/IS");
        assert_eq!(config.interface, "eth0");
        assert_eq!(config.check_interval_seconds, 60);
        assert!(!config.update_while_running);
    }

    #[test]
    fn management_is_opt_in_and_validates_with_machine_configuration() {
        let unmanaged: MachineConfig = serde_json::from_value(serde_json::json!({
            "name": "instrument",
            "host": "instrument"
        }))
        .unwrap();
        assert!(unmanaged.server_management.is_none());

        let managed: MachineConfig = serde_json::from_value(serde_json::json!({
            "name": "instrument",
            "host": "instrument",
            "server_port": 7500,
            "server_token": "secret",
            "server_management": {
                "binary": "/opt/qs-monitor/current/qslib-server-armv7"
            }
        }))
        .unwrap();
        managed
            .server_management
            .as_ref()
            .unwrap()
            .validate(&managed)
            .unwrap();
    }

    #[test]
    fn reconcile_backoff_escalates_and_is_capped() {
        let interval = Duration::from_secs(60);
        assert_eq!(reconcile_delay(interval, 0), interval);
        assert_eq!(reconcile_delay(interval, 1), interval);
        assert_eq!(reconcile_delay(interval, 2), Duration::from_secs(120));
        assert_eq!(reconcile_delay(interval, 4), Duration::from_secs(480));
        assert_eq!(reconcile_delay(interval, 30), MAX_RECONCILE_BACKOFF);
    }

    #[test]
    fn rejects_control_characters_in_the_instrument_password() {
        let machine: MachineConfig = serde_json::from_value(serde_json::json!({
            "name": "instrument",
            "host": "instrument",
            "server_port": 7500,
            "server_management": {
                "binary": "/opt/qs-monitor/current/qslib-server-armv7",
                "scpi_password": "with\nnewline"
            }
        }))
        .unwrap();
        assert!(
            machine
                .server_management
                .as_ref()
                .unwrap()
                .validate(&machine)
                .is_err()
        );

        let spaced: MachineConfig = serde_json::from_value(serde_json::json!({
            "name": "instrument",
            "host": "instrument",
            "server_port": 7500,
            "server_management": {
                "binary": "/opt/qs-monitor/current/qslib-server-armv7",
                "scpi_password": "pass with spaces"
            }
        }))
        .unwrap();
        spaced
            .server_management
            .as_ref()
            .unwrap()
            .validate(&spaced)
            .unwrap();
    }

    #[test]
    fn deployment_uses_the_machine_name_for_its_lock_and_reclaims_its_own() {
        let machine: MachineConfig = serde_json::from_value(serde_json::json!({
            "name": "instrument",
            "host": "instrument",
            "server_port": 7500,
            "server_token": "secret",
            "server_management": {
                "binary": "/opt/qs-monitor/current/qslib-server-armv7"
            }
        }))
        .unwrap();
        let management = machine.server_management.as_ref().unwrap();
        let deployment = deployment(&machine, management, "169.254.1.2:7500".parse().unwrap());
        deployment.validate().unwrap();
        assert_eq!(deployment.lock_owner, "qs-monitor instrument");
        assert!(deployment.reclaim_stale_lock);
    }
}
