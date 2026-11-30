//! Copies of an instrument's kernel log and logcat, taken when it reports a
//! Fatal error. Both are ring buffers on the instrument, which later
//! messages or a restart overwrite.

use crate::config::connect_direct;
use anyhow::{Context, Result};
use log::{info, warn};
use qslib::commands::{AccessLevel, CommandBuilder, ErrorLogEntry, SystemLog, SystemLogQuery};
use qslib::server_client::ServerClient;
use std::path::{Path, PathBuf};
use tokio::time::Duration;

const FETCH_TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Clone, Debug)]
pub(crate) struct SystemLogSettings {
    pub(crate) dir: PathBuf,
    /// Copies kept for each machine.
    pub(crate) copies: usize,
}

/// Where the logs are read from.
pub(crate) enum LogSource {
    /// A new SCPI connection to this host, at Controller access, which
    /// `SYST:EXEC` needs.
    Direct(String),
    Server(ServerClient),
}

/// Copies the logs in the background, into a new directory under
/// `<dir>/<machine>/`, with the error that prompted it.
pub(crate) fn spawn_copy(
    settings: &SystemLogSettings,
    machine: &str,
    source: LogSource,
    entry: &ErrorLogEntry,
    timestamp: chrono::DateTime<chrono::Utc>,
) {
    let settings = settings.clone();
    let machine = machine.to_string();
    let error_line = entry.line.clone();
    tokio::spawn(async move {
        match copy(&settings, &machine, source, &error_line, timestamp).await {
            Ok(dir) => info!("Copied system logs of {machine} to {}", dir.display()),
            Err(error) => warn!("Could not copy system logs of {machine}: {error:#}"),
        }
    });
}

async fn copy(
    settings: &SystemLogSettings,
    machine: &str,
    source: LogSource,
    error_line: &str,
    timestamp: chrono::DateTime<chrono::Utc>,
) -> Result<PathBuf> {
    let machine_dir = settings.dir.join(path_component(machine));
    let dir = machine_dir.join(timestamp.format("%Y%m%dT%H%M%S%.3fZ").to_string());
    tokio::fs::create_dir_all(&dir)
        .await
        .with_context(|| format!("creating {}", dir.display()))?;
    tokio::fs::write(dir.join("error.txt"), format!("{error_line}\n")).await?;
    let logs = match tokio::time::timeout(FETCH_TIMEOUT, fetch(&source)).await {
        Ok(logs) => logs,
        Err(_) => vec![(None, Err(anyhow::anyhow!("timed out reading the logs")))],
    };
    for (log, text) in logs {
        let name = log.map_or("logs", SystemLog::name);
        match text {
            Ok(text) => tokio::fs::write(dir.join(format!("{name}.log")), text).await?,
            Err(error) => {
                warn!("Could not read the {name} log of {machine}: {error:#}");
                tokio::fs::write(dir.join(format!("{name}.error")), format!("{error:#}\n")).await?
            }
        }
    }
    prune(&machine_dir, settings.copies).await?;
    Ok(dir)
}

type FetchedLog = (Option<SystemLog>, Result<String>);

async fn fetch(source: &LogSource) -> Vec<FetchedLog> {
    match source {
        LogSource::Server(server) => {
            let mut logs = Vec::new();
            for log in SystemLog::ALL {
                let text = server.system_log(log.name()).await.map_err(Into::into);
                logs.push((Some(log), text));
            }
            logs
        }
        LogSource::Direct(host) => {
            let connection = match connect_direct(host).await {
                Ok(connection) => connection,
                Err(error) => return vec![(None, Err(error.into()))],
            };
            let logs = match connection.set_access_level(AccessLevel::Controller).await {
                Ok(()) => {
                    let mut logs = Vec::new();
                    for log in SystemLog::ALL {
                        let text = async {
                            Ok::<_, anyhow::Error>(
                                SystemLogQuery(log)
                                    .send(&connection)
                                    .await?
                                    .receive_response()
                                    .await??
                                    .0,
                            )
                        }
                        .await;
                        logs.push((Some(log), text));
                    }
                    logs
                }
                Err(error) => vec![(
                    None,
                    Err(anyhow::Error::from(error).context("setting Controller access")),
                )],
            };
            connection.close().await;
            logs
        }
    }
}

/// Removes all but the newest `keep` copies. Copy directories are named by
/// time, so that they sort in order.
async fn prune(machine_dir: &Path, keep: usize) -> Result<()> {
    let mut copies = Vec::new();
    let mut entries = tokio::fs::read_dir(machine_dir).await?;
    while let Some(entry) = entries.next_entry().await? {
        if entry.file_type().await?.is_dir() {
            copies.push(entry.path());
        }
    }
    copies.sort();
    let excess = copies.len().saturating_sub(keep);
    for old in &copies[..excess] {
        tokio::fs::remove_dir_all(old)
            .await
            .with_context(|| format!("removing {}", old.display()))?;
    }
    Ok(())
}

fn path_component(name: &str) -> String {
    let name = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.') {
                c
            } else {
                '_'
            }
        })
        .collect::<String>()
        .trim_start_matches('.')
        .to_string();
    if name.is_empty() {
        "_".to_string()
    } else {
        name
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn only_the_newest_copies_are_kept() {
        let root = tempfile::tempdir().unwrap();
        for name in [
            "20260101T000000.000Z",
            "20260102T000000.000Z",
            "20260103T000000.000Z",
        ] {
            std::fs::create_dir(root.path().join(name)).unwrap();
        }
        prune(root.path(), 2).await.unwrap();
        let mut left: Vec<_> = std::fs::read_dir(root.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        left.sort();
        assert_eq!(left, ["20260102T000000.000Z", "20260103T000000.000Z"]);
    }

    #[test]
    fn machine_names_are_single_path_components() {
        assert_eq!(path_component("qpcr-1"), "qpcr-1");
        assert_eq!(path_component("../a/b"), "_a_b");
        assert_eq!(path_component(".."), "_");
    }
}
