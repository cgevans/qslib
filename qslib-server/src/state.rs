//! Shared immutable application state and named filesystem contexts.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use axum::http::StatusCode;

use crate::auth::AuthPolicy;
use crate::config::Config;
use crate::error::ServerError;
use crate::events::EventHub;
use crate::operation::OperationStore;
use crate::service::{InstrumentService, ServiceConfig};

#[derive(Clone)]
pub struct AppState(pub Arc<AppStateInner>);

pub struct AppStateInner {
    pub(crate) auth: AuthPolicy,
    pub(crate) max_access: qslib_core::commands::AccessLevel,
    pub(crate) scpi_target: std::net::SocketAddr,
    pub(crate) scpi_password: Option<String>,
    pub(crate) contexts: BTreeMap<String, PathBuf>,
    pub(crate) allow_file_writes: bool,
    pub(crate) allow_controls: bool,
    pub(crate) enable_raw_scpi: bool,
    pub(crate) enable_scpi_tunnel: bool,
    pub(crate) tunnels: Arc<tokio::sync::Semaphore>,
    /// Serializes changes to the instrument-owned file tree.
    pub filesystem_transaction: Arc<tokio::sync::Mutex<()>>,
    pub service: InstrumentService,
    pub(crate) events: EventHub,
    pub(crate) operations: OperationStore,
    pub(crate) started: Instant,
    pub(crate) exe_sha256: String,
}

impl AppState {
    pub fn new(config: &Config, auth: AuthPolicy) -> anyhow::Result<Self> {
        let default_root = std::fs::canonicalize(&config.file_root).map_err(|error| {
            anyhow::anyhow!(
                "failed to canonicalize --file-root {:?}: {error}",
                config.file_root
            )
        })?;
        let contexts = build_contexts(&default_root);
        let events = EventHub::new();
        let operations = OperationStore::new(events.clone());
        let filesystem_transaction = Arc::new(tokio::sync::Mutex::new(()));
        let service = InstrumentService::spawn(
            ServiceConfig {
                target: config.scpi_target,
                password: config.scpi_password.clone(),
                max_access: config.max_access.clone(),
                queue_capacity: config.queue_capacity,
                filesystem_transaction: filesystem_transaction.clone(),
            },
            events.clone(),
        );

        let exe_sha256 = std::env::current_exe()
            .ok()
            .and_then(|path| std::fs::read(path).ok())
            .map(|bytes| sha256_hex(&bytes))
            .unwrap_or_default();

        Ok(Self(Arc::new(AppStateInner {
            auth,
            max_access: config.max_access.clone(),
            scpi_target: config.scpi_target,
            scpi_password: config.scpi_password.clone(),
            contexts,
            allow_file_writes: config.allow_file_writes,
            allow_controls: config.allow_controls,
            enable_raw_scpi: config.enable_raw_scpi,
            enable_scpi_tunnel: config.enable_scpi_tunnel,
            tunnels: Arc::new(tokio::sync::Semaphore::new(config.max_tunnels.max(1))),
            filesystem_transaction,
            service,
            events,
            operations,
            started: Instant::now(),
            exe_sha256,
        })))
    }

    /// Refuse a file write when the server policy disables them.
    pub(crate) fn require_file_writes(&self) -> Result<(), ServerError> {
        if !self.allow_file_writes {
            return Err(ServerError::forbidden(
                "file writes are disabled by server policy",
            ));
        }
        Ok(())
    }

    pub fn context_root(&self, context: &str) -> Result<&Path, ServerError> {
        self.contexts
            .get(&context.to_ascii_lowercase())
            .map(PathBuf::as_path)
            .ok_or_else(|| {
                ServerError::new(
                    StatusCode::NOT_FOUND,
                    "unknown_context",
                    format!("unknown file context {context:?}"),
                )
            })
    }
}

fn build_contexts(default_root: &Path) -> BTreeMap<String, PathBuf> {
    let mut contexts = BTreeMap::new();
    contexts.insert("default".to_string(), default_root.to_path_buf());
    for name in ["experiments", "runs", "logs", "templates", "calibrations"] {
        contexts.insert(name.to_string(), context_path(default_root.join(name)));
    }

    // InstrumentServer stores completion contexts on /sdcard in production.
    let production_layout = default_root == Path::new("/data/vendor/IS");
    for name in ["public_run_complete", "private_run_complete"] {
        let path = if production_layout {
            PathBuf::from("/sdcard").join(name)
        } else {
            default_root.join(name)
        };
        contexts.insert(name.to_string(), context_path(path));
    }
    contexts
}

fn context_path(path: PathBuf) -> PathBuf {
    std::fs::canonicalize(&path).unwrap_or(path)
}

/// Lowercase hexadecimal SHA-256 of `bytes`.
pub fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(bytes);
    let mut output = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write;
        let _ = write!(output, "{byte:02x}");
    }
    output
}

impl std::ops::Deref for AppState {
    type Target = AppStateInner;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// State for unit tests: files under `root`, an unreachable instrument, file
/// writes allowed and no authentication.
#[cfg(test)]
pub(crate) fn unit_test_state(root: &Path) -> AppState {
    use clap::Parser;

    let mut config = Config::parse_from(["qslib-server"]);
    config.listen = "127.0.0.1:0".parse().unwrap();
    config.scpi_target = "127.0.0.1:9".parse().unwrap();
    config.file_root = root.to_path_buf();
    // Ignore the environment variables that clap reads.
    config.auth_config = None;
    config.scpi_password = None;
    config.queue_capacity = 1;
    config.allow_file_writes = true;
    config.max_tunnels = 1;
    AppState::new(&config, AuthPolicy::unauthenticated()).unwrap()
}
