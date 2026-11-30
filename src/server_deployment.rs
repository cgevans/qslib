//! Install and start qslib-server on an instrument over SCPI.
//!
//! Used by qs-monitor's server management and by Python's
//! `Machine.ensure_server`. Every step runs as a shell command through
//! `SYST:EXEC`, which needs Controller access and runs as root on the
//! instrument.

use std::fmt::Write as _;
use std::io::Write as _;
use std::net::SocketAddr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, bail, Context, Result};
use data_encoding::BASE64;
use flate2::write::GzEncoder;
use flate2::Compression;
use log::{info, warn};
use md5::Md5;
use sha2::{Digest, Sha256};

use crate::com::QSConnection;
use crate::parser::{Command, OkResponse};
use crate::server_api::{CapabilitiesDto, HealthDto};
use crate::server_client::{ServerClient, ServerError};

const HTTP_PROBE_TIMEOUT: Duration = Duration::from_secs(4);
const PRIOR_RESTART_TIMEOUT: Duration = Duration::from_secs(20);
const UPLOAD_CHUNK_CHARS: usize = 40_000;
/// Instrument directory for short-lived result files, read back through the
/// InstrumentServer `default` file context.
pub const TRANSFER_CHECK_ROOT: &str = "/data/vendor/IS";

/// How to install and launch qslib-server on one instrument.
#[derive(Debug, Clone)]
pub struct ServerDeployment {
    /// Instrument path for the executable.
    pub remote_path: String,
    /// Base for qslib-server's named file contexts.
    pub file_root: String,
    pub listen: SocketAddr,
    /// With a token, its SHA-256 is installed in `<remote_path>.auth.toml`
    /// with the Controller role, and the server allows file writes and controls. Without one, the
    /// server is started read-only with unauthenticated Observer access.
    pub token: Option<String>,
    /// Name given to the token in the auth configuration.
    pub token_name: String,
    /// With a token, also allow unauthenticated Observer access.
    pub unauthenticated_observer: bool,
    /// Passed to the server in its environment, never on its command line.
    pub scpi_password: Option<String>,
    /// Further server arguments, appended to the launch line.
    pub extra_args: Vec<String>,
    /// Identifies this deployer in the lock owner file, for example
    /// `qs-monitor qpcr-example`. Must be printable text.
    pub lock_owner: String,
    /// Take over a lock left `active` by an earlier deployer with the same
    /// `lock_owner`. Only safe when no other process can use that name.
    pub reclaim_stale_lock: bool,
    /// How long the new server has to report the expected identity.
    pub start_timeout: Duration,
}

/// Result of [`ServerDeployment::install_and_launch`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeployOutcome {
    Deployed,
    /// A ready server answered once the deployment lock was held, so nothing
    /// was changed. Only reported when no prior server was given.
    AlreadyRunning,
}

#[derive(Debug, thiserror::Error)]
pub enum DeploymentError {
    #[error(
        "the qslib-server deployment lock {lock} is held{}; if no deployment is in progress, \
         remove it on the instrument (rm -rf {lock})",
        owner_description(.owner)
    )]
    Locked { lock: String, owner: Option<String> },
    /// The installation may be in an unknown state; the lock is kept and
    /// marked `retained`.
    #[error("qslib-server deployment rollback was incomplete: {message}")]
    RollbackIncomplete { message: String, lock: String },
    #[error("the remote deployment lock {lock} could not be released: {source:#}")]
    LockRelease {
        lock: String,
        /// Whether the new server was running when release failed.
        deployed: bool,
        #[source]
        source: anyhow::Error,
    },
    #[error(transparent)]
    Other(#[from] anyhow::Error),
}

fn owner_description(owner: &Option<String>) -> String {
    match owner {
        Some(owner) => format!(" by {owner:?}"),
        None => " with no readable owner".to_string(),
    }
}

impl ServerDeployment {
    /// Check every value that will appear in an instrument shell command.
    pub fn validate(&self) -> Result<()> {
        validate_remote_path("remote_path", &self.remote_path, false)?;
        validate_remote_path("file_root", &self.file_root, true)?;
        if let Some(token) = &self.token {
            if token.is_empty()
                || token.len() > 4096
                || token.chars().any(char::is_whitespace)
                || token.chars().any(char::is_control)
            {
                bail!("server token must be non-empty and contain no whitespace");
            }
        }
        if let Some(password) = &self.scpi_password {
            if password.is_empty()
                || password.len() > 4096
                || password.chars().any(char::is_control)
            {
                bail!("SCPI password must be non-empty printable text");
            }
        }
        if self.token_name.is_empty()
            || !self
                .token_name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
        {
            bail!(
                "token name contains unsafe characters: {:?}",
                self.token_name
            );
        }
        if self.lock_owner.is_empty()
            || self.lock_owner.len() > 1024
            || self.lock_owner.contains('\\')
            || self.lock_owner.chars().any(char::is_control)
        {
            bail!("lock owner must be non-empty printable text");
        }
        for arg in &self.extra_args {
            // SYST:EXEC quoting and the InstrumentServer's own `$(`
            // expansion make these characters unsafe in any argument.
            if let Some(bad) = arg
                .chars()
                .find(|c| "'\"\\`$".contains(*c) || c.is_control())
            {
                bail!("extra argument {arg:?} contains unsafe character {bad:?}");
            }
        }
        Ok(())
    }

    fn auth_path(&self) -> String {
        format!("{}.auth.toml", self.remote_path)
    }

    fn auth_contents(&self, token: &str) -> Vec<u8> {
        let token_hash = hex_digest::<Sha256>(token.as_bytes());
        let fallback = if self.unauthenticated_observer {
            "unauthenticated_role = \"observer\"\n\n"
        } else {
            ""
        };
        format!(
            "{fallback}[[tokens]]\nname = \"{}\"\nsha256 = \"{token_hash}\"\nrole = \"controller\"\n",
            self.token_name
        )
        .into_bytes()
    }

    fn launch_command(&self, style: LaunchStyle) -> String {
        let remote = shell_quote(&self.remote_path);
        let listen = shell_quote_arbitrary(&self.listen.to_string());
        let root = shell_quote(&self.file_root);
        let log = shell_quote(&format!("{}.log", self.remote_path));
        let previous_log = shell_quote(&format!("{}.log.1", self.remote_path));
        let pid_path = shell_quote(&server_pid_path(&self.remote_path));
        // The password reaches the server through its environment, never argv, so
        // it cannot appear in the instrument's process listings.
        let environment = match self.scpi_password.as_deref() {
            Some(password) => format!(
                "QSLIB_SERVER_SCPI_PASSWORD={} ",
                shell_quote_arbitrary(password)
            ),
            None => String::new(),
        };
        let auth = match (style, self.token.is_some()) {
            (LaunchStyle::Current, true) => format!(
                "--allow-file-writes --allow-controls --auth-config {}",
                shell_quote(&self.auth_path())
            ),
            (LaunchStyle::Legacy, true) => format!(
                "--token-file {}",
                shell_quote(&format!("{}.token", self.remote_path))
            ),
            (_, false) => "--no-auth".to_string(),
        };
        let mut extra = String::new();
        for arg in &self.extra_args {
            write!(extra, " {}", shell_quote_arbitrary(arg))
                .expect("writing to String cannot fail");
        }
        // Rotate one log generation so the instrument's flash is never consumed
        // by an unbounded append-only server log.
        format!(
            "rm -f {pid_path}; if [ -f {log} ]; then mv {log} {previous_log}; fi; \
             {environment}nohup {remote} --listen {listen} --file-root {root} {auth}{extra} >{log} 2>&1 & \
             qslib_pid=$!; {read_start}; printf '%s %s\\n' \"$qslib_pid\" \"$qslib_now\" > {pid_path}; :",
            read_start = stat_start_time_read("$qslib_pid"),
        )
    }

    async fn launch_server(&self, connection: &QSConnection, style: LaunchStyle) -> Result<()> {
        exec_checked(connection, &self.launch_command(style)).await
    }

    /// Install `binary` and start it, replacing `prior` if given.
    ///
    /// The deployment holds `<remote_path>.qslib-deploy.lock` throughout.
    /// Existing files are backed up first and restored if the new server
    /// does not report `sha256` and answer a capability request in time.
    /// With `prior`, the running server is stopped and, on failure,
    /// restarted. Without it, a server that answers `/health` once the lock
    /// is held is left alone, and a process running from `remote_path` that
    /// does not answer is refused.
    pub async fn install_and_launch(
        &self,
        connection: &QSConnection,
        client: &ServerClient,
        binary: &[u8],
        sha256: &str,
        prior: Option<&HealthDto>,
    ) -> Result<DeployOutcome, DeploymentError> {
        self.validate()?;
        let id = deployment_id();
        let lock_path = deployment_lock_path(&self.remote_path);
        self.acquire_lock(connection, &id).await?;

        let result = match prior {
            Some(_) => Ok(()),
            None => match probe_health(client).await {
                Ok(None) => match exact_process_running(connection, &self.remote_path).await {
                    Ok(false) => Ok(()),
                    Ok(true) => Err(anyhow!(
                        "a process using {} is running but {} is unreachable; refusing to \
                         replace it (check the bind address and forwarding path)",
                        self.remote_path,
                        client.base_url()
                    )),
                    Err(error) => Err(error),
                },
                Ok(Some(health)) if health.ready => {
                    return self
                        .release_lock(connection, &id, Ok(DeployOutcome::AlreadyRunning), false)
                        .await;
                }
                Ok(Some(_)) => Err(anyhow!(
                    "qslib-server answered /health while the deployment lock was held \
                     but did not report ready; refusing to replace it"
                )),
                Err(error) => Err(error),
            },
        };
        let result = match result {
            Ok(()) => {
                self.deployment_transaction(connection, client, binary, sha256, prior, &id)
                    .await
            }
            Err(error) => Err(error),
        };

        if let Err(error) = &result {
            if let Some(RollbackIncomplete(message)) = error.downcast_ref::<RollbackIncomplete>() {
                // Mark the lock so that a restarted deployer does not reclaim
                // it and repeatedly modify an uncertain installation.
                let retained =
                    shell_quote_arbitrary(&lock_owner_line(&self.lock_owner, "retained", &id));
                let owner = shell_quote_arbitrary(&format!("{lock_path}/owner"));
                if let Err(error) =
                    exec_checked(connection, &format!("printf '%s\\n' {retained} > {owner}")).await
                {
                    warn!("could not mark the retained deployment lock {lock_path}: {error:#}");
                }
                return Err(DeploymentError::RollbackIncomplete {
                    message: message.clone(),
                    lock: lock_path,
                });
            }
        }
        let deployed = result.is_ok();
        self.release_lock(
            connection,
            &id,
            result.map(|()| DeployOutcome::Deployed),
            deployed,
        )
        .await
    }

    async fn acquire_lock(
        &self,
        connection: &QSConnection,
        id: &str,
    ) -> Result<(), DeploymentError> {
        let lock_path = deployment_lock_path(&self.remote_path);
        let check_name = format!(".qslib-monitor-lock-{id}");
        let check_path = format!("{TRANSFER_CHECK_ROOT}/{check_name}");
        let acquire_result = exec_and_read_check(
            connection,
            &acquire_lock_script(&self.remote_path, &self.lock_owner, id, &check_path),
            &check_name,
            &check_path,
        )
        .await
        .context("acquiring the instrument qslib-server deployment lock")?;
        match String::from_utf8_lossy(&acquire_result).trim() {
            "acquired" => Ok(()),
            "error" => {
                Err(anyhow!("could not write the qslib-server deployment lock owner").into())
            }
            "held" => {
                let owner = read_lock_owner(connection, &self.remote_path, id)
                    .await
                    .unwrap_or_default();
                let reclaim_prefix = format!("{} active ", self.lock_owner);
                if self.reclaim_stale_lock && owner.starts_with(&reclaim_prefix) {
                    let content =
                        shell_quote_arbitrary(&lock_owner_line(&self.lock_owner, "active", id));
                    let owner_path = shell_quote_arbitrary(&format!("{lock_path}/owner"));
                    exec_checked(
                        connection,
                        &format!("printf '%s\\n' {content} > {owner_path}"),
                    )
                    .await
                    .context("reclaiming the instrument qslib-server deployment lock")?;
                    if let Some(stale_id) = stale_deployment_id(&owner, &reclaim_prefix) {
                        info!("removing files left by stale deployment {stale_id} at {lock_path}");
                        if let Err(error) = exec_checked(
                            connection,
                            &stale_files_command(&self.remote_path, stale_id),
                        )
                        .await
                        {
                            warn!(
                                "could not remove files left by deployment {stale_id}: {error:#}"
                            );
                        }
                        let [auth, token] = kept_stale_backups(&self.remote_path, stale_id);
                        info!(
                            "kept any backups of the auth and token files left by deployment \
                             {stale_id}: {auth} {token}"
                        );
                    }
                    Ok(())
                } else {
                    Err(DeploymentError::Locked {
                        lock: lock_path,
                        owner: (!owner.is_empty()).then_some(owner),
                    })
                }
            }
            result => {
                Err(anyhow!("unexpected qslib-server deployment lock result {result:?}").into())
            }
        }
    }

    /// Remove the lock if this deployment still owns it, and combine any
    /// failure with `result`.
    async fn release_lock(
        &self,
        connection: &QSConnection,
        id: &str,
        result: Result<DeployOutcome>,
        deployed: bool,
    ) -> Result<DeployOutcome, DeploymentError> {
        let lock = deployment_lock_path(&self.remote_path);
        let release = exec_checked(
            connection,
            &release_lock_script(&self.remote_path, &self.lock_owner, id),
        )
        .await;
        match (result, release) {
            (Ok(outcome), Ok(())) => Ok(outcome),
            (Ok(_), Err(error)) => Err(DeploymentError::LockRelease {
                lock,
                deployed,
                source: error,
            }),
            (Err(error), Ok(())) => Err(error.into()),
            (Err(error), Err(release_error)) => Err(DeploymentError::LockRelease {
                lock,
                deployed,
                source: error.context(format!(
                    "the deployment failed, and releasing the lock also failed: {release_error:#}"
                )),
            }),
        }
    }

    async fn deployment_transaction(
        &self,
        connection: &QSConnection,
        client: &ServerClient,
        binary: &[u8],
        sha256: &str,
        prior: Option<&HealthDto>,
        id: &str,
    ) -> Result<()> {
        let binary_path = &self.remote_path;
        let auth_path = self.auth_path();
        let legacy_token_path = format!("{binary_path}.token");
        let staged_binary = format!("{binary_path}.qslib-upload-{id}");
        let staged_auth = format!("{auth_path}.qslib-upload-{id}");
        let binary_backup = format!("{binary_path}.qslib-backup-{id}");
        let auth_backup = format!("{auth_path}.qslib-backup-{id}");
        let legacy_token_backup = format!("{legacy_token_path}.qslib-backup-{id}");
        let staged_binary_gz = format!("{staged_binary}.gz");
        let staged_auth_gz = format!("{staged_auth}.gz");
        let staged_and_backups: [&str; 7] = [
            &staged_binary,
            &staged_binary_gz,
            &staged_auth,
            &staged_auth_gz,
            &binary_backup,
            &auth_backup,
            &legacy_token_backup,
        ];

        let snapshot = async {
            snapshot_install_target(connection, binary_path, &binary_backup).await?;
            snapshot_install_target(connection, &auth_path, &auth_backup).await?;
            snapshot_install_target(connection, &legacy_token_path, &legacy_token_backup).await?;
            Ok::<(), anyhow::Error>(())
        }
        .await;
        if let Err(error) = snapshot {
            cleanup_paths(
                connection,
                &[
                    &binary_backup,
                    &format!("{binary_backup}.new"),
                    &auth_backup,
                    &format!("{auth_backup}.new"),
                    &legacy_token_backup,
                    &format!("{legacy_token_backup}.new"),
                ],
            )
            .await;
            return Err(error.context("snapshotting the installed qslib-server"));
        }

        let staged = async {
            if let Some(token) = &self.token {
                upload_file(connection, &staged_auth, &self.auth_contents(token), id).await?;
                exec_checked(
                    connection,
                    &format!("chmod 600 {}", shell_quote(&staged_auth)),
                )
                .await?;
            }
            upload_file(connection, &staged_binary, binary, id).await?;
            exec_checked(
                connection,
                &format!("chmod 755 {}", shell_quote(&staged_binary)),
            )
            .await?;
            exec_checked(
                connection,
                &format!("{} --version >/dev/null 2>&1", shell_quote(&staged_binary)),
            )
            .await
            .context("uploaded qslib-server failed --version on the instrument")?;
            Ok::<(), anyhow::Error>(())
        }
        .await;
        if let Err(error) = staged {
            cleanup_paths(connection, &staged_and_backups).await;
            return Err(error.context("staging qslib-server deployment"));
        }

        if let Some(prior) = prior {
            if let Err(error) = adopt_exact_process(connection, binary_path).await {
                cleanup_paths(connection, &staged_and_backups).await;
                return Err(error);
            }
            if let Err(stop_error) = stop_managed_process(connection, binary_path).await {
                let process_still_running = exact_process_running(connection, binary_path)
                    .await
                    .unwrap_or(true);
                let mut recovery_failure = None;
                if !process_still_running {
                    let style = launch_style(&prior.version);
                    if let Err(error) = self.launch_server(connection, style).await {
                        recovery_failure = Some(format!("relaunch previous server: {error:#}"));
                    } else if let Err(error) =
                        wait_for_prior_server(client, &prior.executable_sha256).await
                    {
                        recovery_failure = Some(error.to_string());
                    }
                }
                cleanup_paths(connection, &staged_and_backups).await;
                if let Some(recovery_failure) = recovery_failure {
                    return Err(RollbackIncomplete(format!(
                        "{recovery_failure}; lock retained at {}; original stop error: {stop_error:#}",
                        deployment_lock_path(binary_path)
                    ))
                    .into());
                }
                return Err(stop_error);
            }
        }

        let install_result = async {
            if self.token.is_some() {
                install_staged(connection, &staged_auth, &auth_path).await?;
            } else {
                exec_checked(connection, &format!("rm -f {}", shell_quote(&auth_path))).await?;
            }
            exec_checked(
                connection,
                &format!("rm -f {}", shell_quote(&legacy_token_path)),
            )
            .await?;
            install_staged(connection, &staged_binary, binary_path).await?;
            self.launch_server(connection, LaunchStyle::Current).await?;
            wait_for_desired_server(client, sha256, self.start_timeout).await
        }
        .await;

        if let Err(deployment_error) = install_result {
            let mut rollback_failures = Vec::new();
            if let Err(error) = stop_managed_process(connection, binary_path).await {
                // A failed launch may have exited before its PID could be used.
                if exact_process_running(connection, binary_path)
                    .await
                    .unwrap_or(true)
                {
                    rollback_failures.push(format!("stop launched process: {error:#}"));
                }
            }
            if rollback_failures.is_empty() {
                for (target, backup) in [
                    (binary_path.as_str(), binary_backup.as_str()),
                    (auth_path.as_str(), auth_backup.as_str()),
                    (legacy_token_path.as_str(), legacy_token_backup.as_str()),
                ] {
                    if let Err(error) = restore_install(connection, target, backup).await {
                        rollback_failures.push(format!("restore {target}: {error:#}"));
                    }
                }

                if let Some(prior) = prior {
                    let style = launch_style(&prior.version);
                    if rollback_failures.is_empty() {
                        if let Err(error) = self.launch_server(connection, style).await {
                            rollback_failures.push(format!("relaunch previous server: {error:#}"));
                        } else if let Err(error) =
                            wait_for_prior_server(client, &prior.executable_sha256).await
                        {
                            rollback_failures.push(error.to_string());
                        }
                    }
                }
            }

            cleanup_paths(
                connection,
                &[
                    &staged_binary,
                    &staged_binary_gz,
                    &staged_auth,
                    &staged_auth_gz,
                ],
            )
            .await;

            if !rollback_failures.is_empty() {
                return Err(RollbackIncomplete(format!(
                    "{}; lock retained at {}; original deployment error: {deployment_error:#}",
                    rollback_failures.join("; "),
                    deployment_lock_path(binary_path)
                ))
                .into());
            }
            return Err(
                deployment_error.context("deploying qslib-server (previous installation restored)")
            );
        }

        cleanup_paths(
            connection,
            &[&binary_backup, &auth_backup, &legacy_token_backup],
        )
        .await;
        Ok(())
    }
}

#[derive(Debug, thiserror::Error)]
#[error("qslib-server deployment rollback was incomplete: {0}")]
struct RollbackIncomplete(String);

/// Probe `/health`, treating an unreachable or slow server as absent.
pub async fn probe_health(client: &ServerClient) -> Result<Option<HealthDto>> {
    match tokio::time::timeout(HTTP_PROBE_TIMEOUT, client.health::<HealthDto>()).await {
        Ok(Ok(health)) => Ok(Some(health)),
        Ok(Err(ServerError::Unreachable { .. } | ServerError::TimedOut { .. })) | Err(_) => {
            Ok(None)
        }
        Ok(Err(error)) => Err(error.into()),
    }
}

/// Check that a `/health` response names qslib-server and its version.
pub fn validate_health_identity(health: &HealthDto) -> Result<()> {
    if health.name != "qslib-server" {
        bail!("configured server port answered but did not identify qslib-server");
    }
    if health.version.is_empty() {
        bail!("qslib-server health response omitted its version");
    }
    Ok(())
}

async fn wait_for_desired_server(
    client: &ServerClient,
    expected_sha256: &str,
    timeout: Duration,
) -> Result<()> {
    let deadline = tokio::time::Instant::now() + timeout;
    let mut last_error: Option<anyhow::Error> = None;
    while tokio::time::Instant::now() < deadline {
        match probe_health(client).await {
            Ok(Some(health)) => {
                // A wrong identity is a foreign service on the port; only that
                // fails immediately. Other errors during startup are retried
                // until the deadline so one transient response cannot roll
                // back an otherwise successful deployment.
                validate_health_identity(&health)?;
                if health.ready && health.executable_sha256 == expected_sha256 {
                    client.invalidate_discovery();
                    match client.capabilities::<CapabilitiesDto>().await {
                        Ok(_) => return Ok(()),
                        Err(error) => last_error = Some(error.into()),
                    }
                }
            }
            Ok(None) => {}
            Err(error) => last_error = Some(error),
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    match last_error {
        Some(error) => Err(error.context(
            "qslib-server did not report the expected executable identity and capabilities",
        )),
        None => {
            bail!("qslib-server did not report the expected executable identity and capabilities")
        }
    }
}

async fn wait_for_prior_server(client: &ServerClient, expected_sha256: &str) -> Result<()> {
    let deadline = tokio::time::Instant::now() + PRIOR_RESTART_TIMEOUT;
    while tokio::time::Instant::now() < deadline {
        if let Ok(Some(health)) = probe_health(client).await {
            if health.name == "qslib-server"
                && health.ready
                && health.executable_sha256 == expected_sha256
            {
                return Ok(());
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    bail!("the previous qslib-server did not return after rollback")
}

/// Whether a process whose executable is `remote_path` is running.
pub async fn exact_process_running(connection: &QSConnection, remote_path: &str) -> Result<bool> {
    Ok(!exact_processes(connection, remote_path).await?.is_empty())
}

async fn exact_processes(connection: &QSConnection, remote_path: &str) -> Result<Vec<(u32, u64)>> {
    let id = deployment_id();
    let check_name = format!(".qslib-monitor-process-{id}");
    let check_path = format!("{TRANSFER_CHECK_ROOT}/{check_name}");
    let command = process_candidates_script(remote_path, &check_path);
    let result = exec_and_read_check(connection, &command, &check_name, &check_path)
        .await
        .context("enumerating qslib-server candidates")?;
    let result = String::from_utf8_lossy(&result);
    let result = result.trim();
    if result == "enumeration-unavailable" {
        bail!("could not safely enumerate qslib-server candidates");
    }
    let candidates = result.split_whitespace().collect::<Vec<_>>();
    if candidates.len() > 64 {
        bail!("instrument returned too many qslib-server process candidates");
    }

    let target_deleted = format!("{remote_path} (deleted)");
    let mut matches = Vec::new();
    for candidate in candidates {
        let pid = candidate
            .parse::<u32>()
            .with_context(|| format!("instrument returned invalid process ID {candidate:?}"))?;
        if pid == 0 {
            bail!("instrument returned invalid process ID 0");
        }
        let command = format!(
            "readlink {} > {} 2>/dev/null; {}; echo \"$qslib_now\" >> {}; :",
            shell_quote(&format!("/proc/{pid}/exe")),
            shell_quote(&check_path),
            stat_start_time_read(&pid.to_string()),
            shell_quote(&check_path),
        );
        let identity = exec_and_read_check(connection, &command, &check_name, &check_path)
            .await
            .with_context(|| format!("identifying qslib-server candidate PID {pid}"))?;
        let identity = String::from_utf8_lossy(&identity);
        let mut lines = identity.lines();
        let executable = lines.next().unwrap_or_default().trim();
        if executable == remote_path || executable == target_deleted {
            let start = lines
                .next()
                .unwrap_or_default()
                .trim()
                .parse::<u64>()
                .with_context(|| {
                    format!("qslib-server candidate PID {pid} has no valid start time")
                })?;
            matches.push((pid, start));
        }
    }
    Ok(matches)
}

/// Run `command`, which writes its result to `check_path` under
/// [`TRANSFER_CHECK_ROOT`], then read that file back and remove it.
pub async fn exec_and_read_check(
    connection: &QSConnection,
    command: &str,
    check_name: &str,
    check_path: &str,
) -> Result<Vec<u8>> {
    if let Err(error) = exec_checked(connection, command).await {
        let _ = exec_system(connection, &format!("rm -f {}", shell_quote(check_path))).await;
        return Err(error);
    }
    read_and_remove_check(connection, check_name, check_path).await
}

async fn read_and_remove_check(
    connection: &QSConnection,
    check_name: &str,
    check_path: &str,
) -> Result<Vec<u8>> {
    let result = connection
        .get_exp_file(&transfer_check_read_path(check_name))
        .await;
    let _ = exec_system(connection, &format!("rm -f {}", shell_quote(check_path))).await;
    result.map_err(Into::into)
}

fn process_candidates_script(remote_path: &str, result_path: &str) -> String {
    let result_path = shell_quote(result_path);
    let process_name = remote_path
        .rsplit('/')
        .next()
        .expect("rsplit yields at least one piece");
    let process_name = shell_quote(process_name);

    // Ask pidof for the small candidate set, then verify only those executable
    // links in separate commands. Command substitution around pidof can stall
    // some InstrumentServer versions, so write its output directly to the
    // transfer check file and force a successful shell status with `:`.
    format!(
        "if command -v pidof >/dev/null 2>&1; then \
         pidof {process_name} > {result_path} 2>/dev/null; \
         elif [ -x /system/bin/busybox ]; then \
         /system/bin/busybox pidof {process_name} > {result_path} 2>/dev/null; \
         else echo enumeration-unavailable > {result_path}; fi; :"
    )
}

async fn adopt_exact_process(connection: &QSConnection, remote_path: &str) -> Result<()> {
    let processes = exact_processes(connection, remote_path).await?;
    let [(pid, start)] = processes.as_slice() else {
        bail!(
            "expected exactly one qslib-server process at the configured path, found {}",
            processes.len()
        );
    };
    let pid_path = shell_quote(&server_pid_path(remote_path));
    let command = format!("printf '%s %s\\n' '{pid}' '{start}' > {pid_path}");
    exec_checked(connection, &command)
        .await
        .context("could not identify exactly one qslib-server process at the configured path")
}

async fn stop_managed_process(connection: &QSConnection, remote_path: &str) -> Result<()> {
    stop_recorded_server(connection, remote_path)
        .await
        .context("could not safely stop the qslib-server process")
}

/// Stop the qslib-server recorded in `<remote_path>.pid`, with TERM and then
/// KILL.
///
/// The recorded process is signalled only while its start time matches the
/// PID file and its executable is `remote_path`, so a stale PID file never
/// leads to another process being signalled. A recorded process that has
/// already exited, including one not yet reaped, counts as stopped.
pub async fn stop_recorded_server(connection: &QSConnection, remote_path: &str) -> Result<()> {
    validate_remote_path("remote_path", remote_path, false)?;
    let pid_path = server_pid_path(remote_path);
    let status = exec_system(connection, &stop_process_script(remote_path)).await?;
    // SYST:EXEC replies with the os.system wait status: the exit code is in
    // the high byte.
    let code = if status & 0xff == 0 { status >> 8 } else { -1 };
    match code {
        0 => Ok(()),
        76 => bail!("there is no {pid_path}; stop the qslib-server manually"),
        77 => bail!("{pid_path} is not a valid PID file; stop the qslib-server manually"),
        78 | 79 => bail!(
            "the process recorded in {pid_path} is not running {remote_path}; it was not signalled"
        ),
        80 => bail!("the qslib-server recorded in {pid_path} did not exit after SIGKILL"),
        _ => bail!("instrument command exited with status {status}"),
    }
}

fn stop_process_script(remote_path: &str) -> String {
    let pid_path = shell_quote(&server_pid_path(remote_path));
    let check_path = shell_quote(&format!("{}.check", server_pid_path(remote_path)));
    let target = shell_quote(remote_path);
    // readlink reports "<path> (deleted)" once the executable file has been
    // replaced; the PID + start-time pair still proves identity, so both
    // spellings are accepted.
    let target_deleted = shell_quote_arbitrary(&format!("{remote_path} (deleted)"));
    // The InstrumentServer treats `$(` as its own command substitution, so
    // every value is passed through a file and loaded with `read`.
    let read_start = stat_start_time_read("$qslib_pid");
    let read_exe = format!(
        "qslib_exe=; readlink /proc/$qslib_pid/exe > {check_path} 2>/dev/null; \
         read qslib_exe < {check_path} 2>/dev/null"
    );
    let still_running =
        format!("{read_start}; [ \"$qslib_now\" = \"$qslib_start\" ] || break; sleep 1");
    format!(
        "[ -f {pid_path} ] || exit 76; \
         read qslib_pid qslib_start < {pid_path} || exit 77; \
         case \"$qslib_pid\" in \"\"|*[!0-9]*) exit 77;; esac; \
         case \"$qslib_start\" in \"\"|*[!0-9]*) exit 77;; esac; \
         {read_start}; \
         if [ \"$qslib_now\" != \"$qslib_start\" ]; then rm -f {pid_path} {check_path}; exit 0; fi; \
         {read_exe}; \
         case \"$qslib_exe\" in {target}|{target_deleted}) ;; *) rm -f {check_path}; exit 78;; esac; \
         kill -TERM \"$qslib_pid\" 2>/dev/null || true; \
         for qslib_wait in 1 2 3 4 5; do {still_running}; done; \
         {read_start}; \
         if [ \"$qslib_now\" = \"$qslib_start\" ]; then \
         {read_exe}; \
         case \"$qslib_exe\" in {target}|{target_deleted}) ;; *) rm -f {check_path}; exit 79;; esac; \
         kill -KILL \"$qslib_pid\" 2>/dev/null || true; fi; \
         for qslib_wait in 1 2 3; do {still_running}; done; \
         {read_start}; rm -f {check_path}; \
         [ \"$qslib_now\" != \"$qslib_start\" ] || exit 80; rm -f {pid_path}"
    )
}

/// Shell text that loads field 22 of `/proc/<pid>/stat`, the process start
/// time, into `qslib_now`, leaving it empty when the process is gone or has
/// exited without being reaped. The instrument has no standalone `awk`, and
/// `$(...)` is consumed by the SCPI parser, so the `read` builtin is the only
/// portable way to extract it.
fn stat_start_time_read(pid: &str) -> String {
    format!(
        "qslib_now=; read qslib_f1 qslib_f2 qslib_f3 qslib_f4 qslib_f5 qslib_f6 qslib_f7 qslib_f8 qslib_f9 qslib_f10 qslib_f11 qslib_f12 qslib_f13 qslib_f14 qslib_f15 qslib_f16 qslib_f17 qslib_f18 qslib_f19 qslib_f20 qslib_f21 qslib_now qslib_rest < /proc/{pid}/stat 2>/dev/null; \
         case \"$qslib_f3\" in Z) qslib_now=;; esac"
    )
}

/// The file recording the PID and start time of the launched server, used by
/// every deployer of the same `remote_path`.
fn server_pid_path(remote_path: &str) -> String {
    format!("{remote_path}.pid")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LaunchStyle {
    Current,
    Legacy,
}

fn launch_style(version: &str) -> LaunchStyle {
    let mut pieces = version.split('.');
    let major = pieces.next().and_then(|part| part.parse::<u64>().ok());
    let minor = pieces.next().and_then(|part| part.parse::<u64>().ok());
    match (major, minor) {
        (Some(0), Some(minor)) if minor < 16 => LaunchStyle::Legacy,
        _ => LaunchStyle::Current,
    }
}

fn deployment_lock_path(remote_path: &str) -> String {
    format!("{remote_path}.qslib-deploy.lock")
}

fn lock_owner_line(owner: &str, state: &str, id: &str) -> String {
    format!("{owner} {state} {id}")
}

fn acquire_lock_script(remote_path: &str, owner: &str, id: &str, result_path: &str) -> String {
    let lock_path = deployment_lock_path(remote_path);
    let lock = shell_quote(&lock_path);
    let owner_path = shell_quote_arbitrary(&format!("{lock_path}/owner"));
    let content = shell_quote_arbitrary(&lock_owner_line(owner, "active", id));
    let result = shell_quote(result_path);
    format!(
        "if mkdir {lock} 2>/dev/null; then \
         if printf '%s\\n' {content} > {owner_path}; then echo acquired > {result}; \
         else rm -f {owner_path}; rmdir {lock}; echo error > {result}; fi; \
         else echo held > {result}; fi; :"
    )
}

/// Remove the lock only if its owner file still names this deployment.
fn release_lock_script(remote_path: &str, owner: &str, id: &str) -> String {
    let lock_path = deployment_lock_path(remote_path);
    let lock = shell_quote(&lock_path);
    let owner_path = shell_quote_arbitrary(&format!("{lock_path}/owner"));
    let content = shell_quote_arbitrary(&lock_owner_line(owner, "active", id));
    format!(
        "qslib_owner=; read qslib_owner < {owner_path} 2>/dev/null; \
         if [ \"$qslib_owner\" != {content} ]; then exit 74; fi; \
         rm -f {owner_path}; rmdir {lock}"
    )
}

/// The id of the deployment named in a reclaimable owner line, if it has the
/// form [`deployment_id`] produces.
fn stale_deployment_id<'a>(owner: &'a str, reclaim_prefix: &str) -> Option<&'a str> {
    let id = owner.strip_prefix(reclaim_prefix)?;
    (!id.is_empty()
        && id
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f')))
    .then_some(id)
}

/// A command removing the binary upload and backup, the staged auth file and
/// the transfer check files that deployment `id` creates, for a deployment
/// that did not finish. Backups of the auth and legacy token files are kept,
/// since they may hold tokens this code did not write; see
/// [`kept_stale_backups`].
fn stale_files_command(remote_path: &str, id: &str) -> String {
    let auth = format!("{remote_path}.auth.toml");
    let paths = [
        format!("{remote_path}.qslib-upload-{id}"),
        format!("{remote_path}.qslib-upload-{id}.gz"),
        format!("{remote_path}.qslib-backup-{id}"),
        format!("{remote_path}.qslib-backup-{id}.new"),
        format!("{auth}.qslib-upload-{id}"),
        format!("{auth}.qslib-upload-{id}.gz"),
        format!("{TRANSFER_CHECK_ROOT}/.qslib-monitor-check-{id}"),
        format!("{TRANSFER_CHECK_ROOT}/.qslib-monitor-lock-{id}"),
        format!("{TRANSFER_CHECK_ROOT}/.qslib-monitor-lockowner-{id}"),
    ];
    let mut command = "rm -f".to_string();
    for path in paths {
        write!(command, " {}", shell_quote(&path)).expect("writing to String cannot fail");
    }
    command
}

/// Backups of deployment `id` that reclaiming its lock leaves in place.
fn kept_stale_backups(remote_path: &str, id: &str) -> [String; 2] {
    [
        format!("{remote_path}.auth.toml.qslib-backup-{id}"),
        format!("{remote_path}.token.qslib-backup-{id}"),
    ]
}

async fn read_lock_owner(connection: &QSConnection, remote_path: &str, id: &str) -> Option<String> {
    let check_name = format!(".qslib-monitor-lockowner-{id}");
    let check_path = format!("{TRANSFER_CHECK_ROOT}/{check_name}");
    let owner_path = format!("{}/owner", deployment_lock_path(remote_path));
    exec_system(
        connection,
        &format!(
            "{{ cat {} 2>/dev/null || :; }} > {}",
            shell_quote_arbitrary(&owner_path),
            shell_quote(&check_path)
        ),
    )
    .await
    .ok()?;
    read_and_remove_check(connection, &check_name, &check_path)
        .await
        .ok()
        .map(|bytes| String::from_utf8_lossy(&bytes).trim().to_string())
}

async fn upload_file(
    connection: &QSConnection,
    remote_path: &str,
    data: &[u8],
    deployment_id: &str,
) -> Result<()> {
    let chunks = compressed_base64_chunks(data, UPLOAD_CHUNK_CHARS)?;
    let gzip_path = format!("{remote_path}.gz");
    let check_name = format!(".qslib-monitor-check-{deployment_id}");
    let check_path = format!("{TRANSFER_CHECK_ROOT}/{check_name}");
    exec_checked(
        connection,
        &format!(
            "rm -f {} {} {}",
            shell_quote(remote_path),
            shell_quote(&gzip_path),
            shell_quote(&check_path)
        ),
    )
    .await?;
    for chunk in chunks {
        exec_checked(
            connection,
            &format!("echo -n {chunk} | base64 -d >> {}", shell_quote(&gzip_path)),
        )
        .await?;
    }
    exec_checked(
        connection,
        &format!("gunzip -f {}", shell_quote(&gzip_path)),
    )
    .await?;
    exec_checked(
        connection,
        &format!(
            "( wc -c {}; if command -v md5sum >/dev/null; then md5sum {}; fi ) > {}",
            shell_quote(remote_path),
            shell_quote(remote_path),
            shell_quote(&check_path)
        ),
    )
    .await?;

    let check = read_and_remove_check(connection, &check_name, &check_path).await?;
    let check = String::from_utf8_lossy(&check);
    let actual_size = check
        .split_whitespace()
        .next()
        .and_then(|word| word.parse::<usize>().ok());
    if actual_size != Some(data.len()) {
        bail!(
            "instrument upload size mismatch for {remote_path}: expected {}, response {check:?}",
            data.len()
        );
    }
    let local_md5 = hex_digest::<Md5>(data);
    let remote_md5s = check
        .split_whitespace()
        .filter(|word| word.len() == 32 && word.bytes().all(|byte| byte.is_ascii_hexdigit()))
        .collect::<Vec<_>>();
    if !remote_md5s.is_empty() && !remote_md5s.contains(&local_md5.as_str()) {
        bail!("instrument upload checksum mismatch for {remote_path}");
    }
    Ok(())
}

fn compressed_base64_chunks(data: &[u8], chunk_chars: usize) -> Result<Vec<String>> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::best());
    encoder.write_all(data)?;
    let encoded = BASE64.encode(&encoder.finish()?);
    let step = chunk_chars.max(4) - (chunk_chars.max(4) % 4);
    Ok(encoded
        .as_bytes()
        .chunks(step)
        .map(|chunk| String::from_utf8(chunk.to_vec()).expect("base64 is ASCII"))
        .collect())
}

async fn snapshot_install_target(
    connection: &QSConnection,
    target: &str,
    backup: &str,
) -> Result<()> {
    let temporary = format!("{backup}.new");
    exec_checked(
        connection,
        &format!(
            "rm -f {backup} {temporary}; if [ -e {target} ]; then cp -p {target} {temporary} && mv {temporary} {backup}; fi",
            backup = shell_quote(backup),
            temporary = shell_quote(&temporary),
            target = shell_quote(target),
        ),
    )
    .await
}

async fn install_staged(connection: &QSConnection, staged: &str, target: &str) -> Result<()> {
    exec_checked(
        connection,
        &format!(
            "mv {staged} {target}",
            staged = shell_quote(staged),
            target = shell_quote(target),
        ),
    )
    .await
}

async fn restore_install(connection: &QSConnection, target: &str, backup: &str) -> Result<()> {
    exec_checked(
        connection,
        &format!(
            "if [ -e {backup} ]; then mv {backup} {target}; else rm -f {target}; fi",
            backup = shell_quote(backup),
            target = shell_quote(target),
        ),
    )
    .await
}

async fn cleanup_paths(connection: &QSConnection, paths: &[&str]) {
    let mut command = "rm -f".to_string();
    for path in paths {
        write!(command, " {}", shell_quote(path)).expect("writing to String cannot fail");
    }
    if let Err(error) = exec_system(connection, &command).await {
        warn!("could not clean qslib-server deployment artifacts: {error:#}");
    }
}

/// Run a shell command with `SYST:EXEC` and fail on a non-zero status.
pub async fn exec_checked(connection: &QSConnection, command: &str) -> Result<()> {
    let status = exec_system(connection, command).await?;
    if status != 0 {
        // Do not include the command: transfer commands can contain binary or
        // authentication-derived payloads.
        bail!("instrument command exited with status {status}");
    }
    Ok(())
}

async fn exec_system(connection: &QSConnection, shell_command: &str) -> Result<i32> {
    let command = Command::new("SYST:EXEC").with_arg(shell_command.to_string());
    let mut response = connection.send_command(command).await?;
    let response: OkResponse = response
        .get_response()
        .await?
        .map_err(|error| anyhow!("instrument rejected system command: {error}"))?;
    let status = response
        .args
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(" ");
    let status = status.trim();
    if status.is_empty() {
        return Ok(0);
    }
    status
        .parse::<i32>()
        .with_context(|| format!("instrument returned invalid command status {status:?}"))
}

/// Check that `value` is a normalized absolute path made of characters that
/// are safe in instrument shell commands.
pub fn validate_remote_path(name: &str, value: &str, allow_root: bool) -> Result<()> {
    validate_remote_value(name, value)?;
    // Instrument paths are POSIX paths whatever the host, so std::path is not used.
    if !value.starts_with('/')
        || value.split('/').any(|part| part == "." || part == "..")
        || value.contains("//")
        || (value.ends_with('/') && value != "/")
        || (!allow_root && value == "/")
    {
        bail!("{name} must be a normalized absolute path");
    }
    Ok(())
}

/// Check that `value` contains only characters that are safe, unquoted or
/// in single quotes, in instrument shell commands.
pub fn validate_remote_value(name: &str, value: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > 1024
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"/._:-".contains(&byte))
    {
        bail!("{name} contains unsafe characters: {value:?}");
    }
    Ok(())
}

/// Single-quote a value already checked by [`validate_remote_value`].
pub fn shell_quote(value: &str) -> String {
    debug_assert!(validate_remote_value("shell value", value).is_ok());
    format!("'{value}'")
}

/// POSIX single-quote escaping for values outside the strict remote-value
/// charset (passwords, strings containing spaces). Control characters are
/// still rejected by validation before any value reaches this.
fn shell_quote_arbitrary(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

/// EXP:READ? resolves bare paths in the InstrumentServer `experiments`
/// context, but transfer check files are written to the `default` context
/// root, so reads must name that context explicitly.
fn transfer_check_read_path(check_name: &str) -> String {
    format!("default:{check_name}")
}

/// A unique name for this deployment's temporary files.
pub fn deployment_id() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("{nanos:032x}")
}

/// Lower-case hexadecimal SHA-256 of `data`.
pub fn sha256_hex(data: &[u8]) -> String {
    hex_digest::<Sha256>(data)
}

fn hex_digest<D: Digest>(data: &[u8]) -> String {
    hex::encode(D::digest(data))
}

#[cfg(test)]
mod tests {
    use std::io::Read;
    use std::path::Path;
    use std::process::Command as ProcessCommand;

    use flate2::read::GzDecoder;

    use super::*;
    use crate::commands::CommandBuilder;
    use crate::parser::Value;

    fn test_deployment() -> ServerDeployment {
        ServerDeployment {
            remote_path: "/data/qslib-server".into(),
            file_root: "/data/vendor/IS".into(),
            listen: "169.254.217.190:7500".parse().unwrap(),
            token: None,
            token_name: "qs-monitor".into(),
            unauthenticated_observer: false,
            scpi_password: None,
            extra_args: Vec::new(),
            lock_owner: "qs-monitor qpcr-example".into(),
            reclaim_stale_lock: true,
            start_timeout: Duration::from_secs(20),
        }
    }

    fn with_token() -> ServerDeployment {
        ServerDeployment {
            token: Some("top-secret".into()),
            ..test_deployment()
        }
    }

    #[test]
    fn current_launch_uses_role_auth_without_exposing_the_token() {
        let command = with_token().launch_command(LaunchStyle::Current);
        assert!(command.contains("--listen '169.254.217.190:7500'"));
        assert!(command.contains("--auth-config '/data/qslib-server.auth.toml'"));
        assert!(command.contains("--allow-file-writes --allow-controls"));
        assert!(!command.contains("top-secret"));
        assert!(!command.contains("--no-auth"));
    }

    #[test]
    fn anonymous_launch_is_observer_only() {
        let command = test_deployment().launch_command(LaunchStyle::Current);
        assert!(command.contains(" --no-auth "));
        assert!(!command.contains("--allow-controls"));
    }

    #[test]
    fn launch_appends_quoted_extra_arguments() {
        let deployment = ServerDeployment {
            extra_args: vec!["--log".into(), "/data/server log".into()],
            ..test_deployment()
        };
        deployment.validate().unwrap();
        let command = deployment.launch_command(LaunchStyle::Current);
        assert!(command.contains("--no-auth '--log' '/data/server log' >'/data/qslib-server.log'"));
    }

    #[test]
    fn rejects_extra_arguments_unsafe_for_system_exec() {
        for arg in ["$(reboot)", "a'b", "a\"b", "a\\b", "a`b", "a\nb"] {
            let deployment = ServerDeployment {
                extra_args: vec![arg.into()],
                ..test_deployment()
            };
            assert!(deployment.validate().is_err(), "{arg:?}");
        }
    }

    #[test]
    fn structured_system_exec_keeps_the_shell_script_in_one_scpi_argument() {
        let shell = with_token().launch_command(LaunchStyle::Current);
        let serialized = Command::new("SYST:EXEC").with_arg(shell.clone()).to_bytes();
        let parsed = Command::try_from(serialized).unwrap();
        assert_eq!(parsed.command, b"SYST:EXEC");
        match parsed.args.as_slice() {
            [Value::String(value) | Value::QuotedString(value)] => assert_eq!(value, &shell),
            args => panic!("unexpected SYST:EXEC argument shape: {args:?}"),
        }
    }

    #[test]
    fn auth_file_contains_only_the_token_digest() {
        let auth = String::from_utf8(with_token().auth_contents("top-secret")).unwrap();
        assert!(!auth.contains("top-secret"));
        assert!(auth.contains("name = \"qs-monitor\""));
        assert!(auth.contains("role = \"controller\""));
        assert!(auth.contains(&hex_digest::<Sha256>(b"top-secret")));
        assert!(!auth.contains("unauthenticated_role"));
    }

    #[test]
    fn auth_file_can_allow_observers() {
        let deployment = ServerDeployment {
            unauthenticated_observer: true,
            ..with_token()
        };
        let auth = String::from_utf8(deployment.auth_contents("top-secret")).unwrap();
        assert!(auth.starts_with("unauthenticated_role = \"observer\"\n\n[[tokens]]\n"));
        assert!(auth.contains("role = \"controller\""));
    }

    #[test]
    fn upload_chunks_round_trip_and_are_base64_aligned() {
        let data = (0..150_003).map(|i| (i % 251) as u8).collect::<Vec<_>>();
        let chunks = compressed_base64_chunks(&data, 40_003).unwrap();
        assert!(chunks.iter().all(|chunk| chunk.len() % 4 == 0));
        let compressed = chunks
            .iter()
            .flat_map(|chunk| BASE64.decode(chunk.as_bytes()).unwrap())
            .collect::<Vec<_>>();
        let mut decoder = GzDecoder::new(compressed.as_slice());
        let mut decoded = Vec::new();
        decoder.read_to_end(&mut decoded).unwrap();
        assert_eq!(decoded, data);
    }

    #[test]
    fn rejects_unsafe_or_non_normalized_remote_paths() {
        for value in [
            "/data/x;reboot",
            "$(reboot)",
            "/data/with space",
            "/data/quote'",
            "/data/../tmp/server",
            "/data//server",
            "/data/server/",
            "/",
            "qslib-server",
        ] {
            assert!(validate_remote_path("remote_path", value, false).is_err());
        }
    }

    #[test]
    fn recognizes_legacy_server_versions_for_rollback() {
        assert_eq!(launch_style("0.15.2"), LaunchStyle::Legacy);
        assert_eq!(launch_style("0.16.0"), LaunchStyle::Current);
        assert_eq!(launch_style("1.0.0"), LaunchStyle::Current);
    }

    #[test]
    fn transfer_checks_read_through_the_default_file_context() {
        // EXP:READ? without a context prefix resolves in the experiments
        // context, not the default root the check files are written to.
        assert_eq!(
            transfer_check_read_path(".qslib-monitor-check-1f"),
            "default:.qslib-monitor-check-1f"
        );
    }

    #[test]
    fn shell_quote_arbitrary_escapes_single_quotes() {
        assert_eq!(shell_quote_arbitrary("plain"), "'plain'");
        assert_eq!(shell_quote_arbitrary("a b"), "'a b'");
        assert_eq!(shell_quote_arbitrary("it's"), "'it'\\''s'");
    }

    #[test]
    fn launch_forwards_the_instrument_password_through_the_environment() {
        let deployment = ServerDeployment {
            scpi_password: Some("instrument-pass".into()),
            ..with_token()
        };
        let command = deployment.launch_command(LaunchStyle::Current);
        assert!(command.contains("QSLIB_SERVER_SCPI_PASSWORD='instrument-pass' nohup"));
        assert!(!command.contains("--scpi-password"));

        let without = with_token().launch_command(LaunchStyle::Current);
        assert!(!without.contains("QSLIB_SERVER_SCPI_PASSWORD"));
    }

    #[test]
    fn launch_rotates_the_previous_server_log() {
        let command = test_deployment().launch_command(LaunchStyle::Current);
        assert!(
            command
                .contains("if [ -f '/data/qslib-server.log' ]; then mv '/data/qslib-server.log' '/data/qslib-server.log.1'; fi")
        );
        assert!(command.contains(">'/data/qslib-server.log' 2>&1"));
        assert!(!command.contains(">>'/data/qslib-server.log'"));
        assert!(!command.contains("$("));
        assert!(!command.contains("awk"));
        assert!(command.ends_with("; :"));
    }

    #[test]
    fn start_time_is_read_from_the_twenty_second_stat_field() {
        let text = stat_start_time_read("$qslib_pid");
        let words: Vec<&str> = text.split_whitespace().collect();
        let position = words.iter().position(|word| *word == "qslib_now").unwrap();
        assert_eq!(position, 1 + 22, "{text}");
        assert!(text.contains("< /proc/$qslib_pid/stat 2>/dev/null;"));
        assert!(text.ends_with("case \"$qslib_f3\" in Z) qslib_now=;; esac"));
        assert!(!text.contains("$("));
    }

    #[test]
    fn deployment_lock_stamps_an_owner() {
        assert_eq!(
            deployment_lock_path("/data/qslib-server"),
            "/data/qslib-server.qslib-deploy.lock"
        );
        let script = acquire_lock_script(
            "/data/qslib-server",
            "qs-monitor qpcr-example",
            "deadbeef",
            "/data/vendor/IS/lock-result",
        );
        assert!(script.contains("mkdir '/data/qslib-server.qslib-deploy.lock'"));
        assert!(script.contains("'qs-monitor qpcr-example active deadbeef'"));
        assert!(script.contains("echo acquired > '/data/vendor/IS/lock-result'"));
        assert!(!script.contains("grep"));
        assert!(!script.contains("$("));
        assert!(!script.contains("exit "));
    }

    fn run_sh(script: &str) -> Option<i32> {
        ProcessCommand::new("sh")
            .arg("-c")
            .arg(script)
            .status()
            .unwrap()
            .code()
    }

    #[test]
    fn lock_release_removes_only_this_deployments_lock() {
        let directory = tempfile::tempdir().unwrap();
        let remote = directory.path().join("qslib-server");
        let remote = remote.to_str().unwrap();
        let lock = deployment_lock_path(remote);
        let owner = format!("{lock}/owner");

        std::fs::create_dir(&lock).unwrap();
        std::fs::write(&owner, "qslib host active other\n").unwrap();
        assert_eq!(
            run_sh(&release_lock_script(remote, "qslib host", "mine")),
            Some(74)
        );
        assert!(Path::new(&owner).exists());

        std::fs::write(&owner, "qslib host active mine\n").unwrap();
        assert_eq!(
            run_sh(&release_lock_script(remote, "qslib host", "mine")),
            Some(0)
        );
        assert!(!Path::new(&lock).exists());
    }

    #[test]
    fn only_a_deployment_id_in_a_reclaimable_owner_line_is_cleaned_up() {
        let prefix = "qs-monitor qpcr-example active ";
        assert_eq!(
            stale_deployment_id("qs-monitor qpcr-example active 0deadbeef", prefix),
            Some("0deadbeef")
        );
        assert_eq!(
            stale_deployment_id(&format!("{prefix}{}", deployment_id()), prefix).map(str::len),
            Some(32)
        );
        for owner in [
            "qs-monitor qpcr-example active ",
            "qs-monitor qpcr-example active 0abc extra",
            "qs-monitor qpcr-example active ..",
            "qs-monitor qpcr-example active 0ABC",
            "qs-monitor qpcr-example retained 0abc",
            "qs-monitor other active 0abc",
        ] {
            assert_eq!(stale_deployment_id(owner, prefix), None, "{owner}");
        }
    }

    #[test]
    fn stale_files_command_removes_only_that_deployments_files() {
        let directory = tempfile::tempdir().unwrap();
        let remote = directory.path().join("qslib-server");
        let remote = remote.to_str().unwrap();
        let stale = [
            format!("{remote}.qslib-upload-0abc"),
            format!("{remote}.qslib-upload-0abc.gz"),
            format!("{remote}.qslib-backup-0abc"),
            format!("{remote}.qslib-backup-0abc.new"),
            format!("{remote}.auth.toml.qslib-upload-0abc"),
            format!("{remote}.auth.toml.qslib-upload-0abc.gz"),
        ];
        let [auth_backup, token_backup] = kept_stale_backups(remote, "0abc");
        let kept = [
            remote.to_string(),
            format!("{remote}.auth.toml"),
            format!("{remote}.qslib-backup-0def"),
            auth_backup,
            token_backup,
        ];
        for path in stale.iter().chain(&kept) {
            std::fs::write(path, "x").unwrap();
        }
        assert_eq!(run_sh(&stale_files_command(remote, "0abc")), Some(0));
        for path in &stale {
            assert!(!Path::new(path).exists(), "{path}");
        }
        for path in &kept {
            assert!(Path::new(path).exists(), "{path}");
        }
    }

    #[test]
    fn stop_script_accepts_a_replaced_executable_link() {
        let script = stop_process_script("/data/qslib-server");
        assert!(script.contains("'/data/qslib-server'|'/data/qslib-server (deleted)'"));
        assert!(!script.contains("$("));
        assert!(!script.contains("awk"));
        assert!(script.contains("read qslib_exe < '/data/qslib-server.pid.check'"));
    }

    /// A running process that is not the deployed server, with its PID and
    /// start time, as a stale PID file can name it.
    #[cfg(target_os = "linux")]
    fn unrelated_process() -> (std::process::Child, String) {
        let child = ProcessCommand::new("sleep").arg("30").spawn().unwrap();
        let stat = std::fs::read_to_string(format!("/proc/{}/stat", child.id())).unwrap();
        let after_name = &stat[stat.rfind(')').unwrap() + 2..];
        let start = after_name.split(' ').nth(19).unwrap().to_string();
        (child, start)
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn stop_script_does_not_signal_a_reused_pid() {
        let directory = tempfile::tempdir().unwrap();
        let target = directory.path().join("qslib-server");
        let target = target.to_str().unwrap();
        let (mut child, start) = unrelated_process();
        let pid_path = server_pid_path(target);
        std::fs::write(&pid_path, format!("{} {start}\n", child.id())).unwrap();

        assert_eq!(run_sh(&stop_process_script(target)), Some(78));
        assert!(
            child.try_wait().unwrap().is_none(),
            "the process was signalled"
        );
        assert!(Path::new(&pid_path).exists());
        child.kill().unwrap();
        child.wait().unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn stop_script_treats_a_changed_start_time_as_already_stopped() {
        let directory = tempfile::tempdir().unwrap();
        let target = directory.path().join("qslib-server");
        let target = target.to_str().unwrap();
        let (mut child, start) = unrelated_process();
        let pid_path = server_pid_path(target);
        let stale_start = start.parse::<u64>().unwrap() + 1;
        std::fs::write(&pid_path, format!("{} {stale_start}\n", child.id())).unwrap();

        assert_eq!(run_sh(&stop_process_script(target)), Some(0));
        assert!(
            child.try_wait().unwrap().is_none(),
            "the process was signalled"
        );
        assert!(!Path::new(&pid_path).exists());
        child.kill().unwrap();
        child.wait().unwrap();
    }

    #[test]
    fn stop_script_without_a_pid_file_reports_status_76() {
        let directory = tempfile::tempdir().unwrap();
        let target = directory.path().join("qslib-server");
        assert_eq!(
            run_sh(&stop_process_script(target.to_str().unwrap())),
            Some(76)
        );
    }

    #[test]
    fn process_detection_uses_pidof_without_command_substitution_or_proc_scan() {
        let script = process_candidates_script(
            "/data/qslib-server",
            "/data/vendor/IS/.qslib-monitor-process-test",
        );
        assert!(
            script.contains("pidof 'qslib-server' > '/data/vendor/IS/.qslib-monitor-process-test'")
        );
        assert!(script.contains("echo enumeration-unavailable"));
        assert!(script.ends_with("fi; :"));
        assert!(!script.contains("$("));
        assert!(!script.contains("/proc/"));
    }

    #[test]
    fn process_detection_uses_the_configured_binary_name() {
        let script = process_candidates_script("/data/custom-server", "/data/vendor/IS/check");
        assert!(script.contains("pidof 'custom-server'"));
        assert!(!script.contains("pidof 'qslib-server'"));
    }

    #[test]
    fn process_detection_reports_absence_without_a_nonzero_shell_status() {
        let directory = tempfile::tempdir().unwrap();
        let target = directory.path().join("definitely-not-running");
        let result = directory.path().join("result");
        let script = process_candidates_script(target.to_str().unwrap(), result.to_str().unwrap());
        assert_eq!(run_sh(&script), Some(0));
        assert_eq!(std::fs::read_to_string(result).unwrap(), "");
    }

    #[test]
    fn no_script_uses_instrument_command_substitution() {
        let deployment = with_token();
        for script in [
            deployment.launch_command(LaunchStyle::Current),
            deployment.launch_command(LaunchStyle::Legacy),
            stop_process_script("/data/qslib-server"),
            acquire_lock_script("/data/qslib-server", "qslib host", "1", "/data/vendor/IS/r"),
            release_lock_script("/data/qslib-server", "qslib host", "1"),
        ] {
            assert!(!script.contains("$("), "{script}");
        }
    }
}
