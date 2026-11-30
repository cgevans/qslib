use std::path::{Path, PathBuf};

use axum::http::StatusCode;
use serde_json::json;

use crate::error::ServerError;
use crate::fsutil::{existing_paths, remove_path_raw, remove_paths_checked, restore_path_checked};

#[derive(Debug, Clone)]
pub(crate) struct StartRunFiles {
    pub(crate) working: PathBuf,
    pub(crate) completed: PathBuf,
    pub(crate) working_backup: PathBuf,
    pub(crate) completed_backup: PathBuf,
}

impl StartRunFiles {
    pub(crate) fn prepare(&self) -> Result<(), ServerError> {
        if self.working.exists() {
            std::fs::rename(&self.working, &self.working_backup).map_err(|error| {
                ServerError::internal(format!("failed to back up working experiment: {error}"))
            })?;
        }
        if self.completed.exists() {
            if let Err(error) = std::fs::rename(&self.completed, &self.completed_backup) {
                let failure =
                    ServerError::internal(format!("failed to back up completed run: {error}"));
                if let Err(restore_error) =
                    restore_path_checked(&self.working_backup, &self.working)
                {
                    return Err(recovery_failure(
                        "completed-run backup failed and working-experiment restoration was incomplete",
                        vec![format!(
                            "failed to restore working experiment backup: {restore_error}"
                        )],
                        [
                            self.working_backup.as_path(),
                            self.completed_backup.as_path(),
                        ],
                        Some(&failure),
                    ));
                }
                return Err(failure);
            }
        }
        Ok(())
    }

    pub(crate) fn merge(&self, staged: &Path) -> Result<(), ServerError> {
        let parent = self
            .working
            .parent()
            .ok_or_else(|| ServerError::internal("working experiment has no parent"))?;
        let merged = parent.join(format!(".qslib-merge-{}", uuid::Uuid::new_v4()));
        copy_tree(&self.working, &merged, false)?;
        if let Err(error) = copy_tree(staged, &merged, true) {
            return match remove_path_raw(&merged) {
                Ok(()) => Err(error),
                Err(cleanup_error) => Err(ServerError::internal(format!(
                    "{}; failed to remove incomplete merge tree {}: {cleanup_error}",
                    error.message,
                    merged.display()
                ))
                .outcome("unknown")
                .details(json!({"preserved_paths": [merged.display().to_string()]}))),
            };
        }
        for metadata in [
            crate::package::PACKAGE_FILE,
            crate::package::PACKAGE_ETAG_FILE,
        ] {
            remove_path_raw(&merged.join(metadata)).map_err(|error| {
                ServerError::internal(format!(
                    "failed to remove staging metadata from merged experiment: {error}"
                ))
                .outcome("unknown")
                .details(json!({"preserved_paths": [merged.display().to_string()]}))
            })?;
        }
        let generated = parent.join(format!(".qslib-generated-{}", uuid::Uuid::new_v4()));
        std::fs::rename(&self.working, &generated).map_err(|error| {
            ServerError::internal(format!("failed to preserve generated experiment: {error}"))
        })?;
        if let Err(error) = std::fs::rename(&merged, &self.working) {
            let mut recovery_errors = Vec::new();
            if let Err(restore_error) = restore_path_checked(&generated, &self.working) {
                recovery_errors.push(format!(
                    "failed to restore generated experiment: {restore_error}"
                ));
            }
            if let Err(cleanup_error) = remove_path_raw(&merged) {
                recovery_errors.push(format!("failed to remove merge tree: {cleanup_error}"));
            }
            let mut server_error =
                ServerError::internal(format!("failed to install staged experiment: {error}"));
            if !recovery_errors.is_empty() {
                server_error = server_error.outcome("unknown").details(json!({
                    "recovery_errors": recovery_errors,
                    "preserved_paths": existing_paths([generated.as_path(), merged.as_path()]),
                }));
            }
            return Err(server_error);
        }
        remove_path_raw(&generated).map_err(|error| {
            ServerError::internal(format!(
                "staged experiment was installed but generated-tree cleanup failed: {error}"
            ))
            .outcome("unknown")
            .details(json!({"preserved_paths": [generated.display().to_string()]}))
        })
    }

    pub(crate) fn finish(&self) -> Result<(), ServerError> {
        let cleanup_errors = remove_paths_checked([
            (&self.working_backup, "working experiment backup"),
            (&self.completed_backup, "completed run backup"),
        ]);
        if cleanup_errors.is_empty() {
            Ok(())
        } else {
            Err(recovery_failure(
                "run start succeeded but backup cleanup was incomplete",
                cleanup_errors,
                [
                    self.working_backup.as_path(),
                    self.completed_backup.as_path(),
                ],
                None,
            ))
        }
    }

    pub(crate) fn rollback(&self) -> Vec<String> {
        let mut errors = Vec::new();
        match remove_path_raw(&self.working) {
            Ok(()) => {
                if let Err(error) = restore_path_checked(&self.working_backup, &self.working) {
                    errors.push(format!(
                        "failed to restore working experiment backup: {error}"
                    ));
                }
            }
            Err(error) => errors.push(format!(
                "failed to remove newly-created working experiment: {error}"
            )),
        }
        if let Err(error) = restore_path_checked(&self.completed_backup, &self.completed) {
            errors.push(format!("failed to restore completed run backup: {error}"));
        }
        errors
    }
}

fn copy_tree(source: &Path, destination: &Path, overwrite: bool) -> Result<(), ServerError> {
    std::fs::create_dir_all(destination).map_err(|error| {
        ServerError::internal(format!("failed to create merged directory: {error}"))
    })?;
    for entry in std::fs::read_dir(source).map_err(|error| {
        ServerError::internal(format!("failed to read experiment directory: {error}"))
    })? {
        let entry = entry.map_err(|error| {
            ServerError::internal(format!("failed to read experiment entry: {error}"))
        })?;
        let file_type = entry.file_type().map_err(|error| {
            ServerError::internal(format!("failed to inspect experiment entry: {error}"))
        })?;
        let output = destination.join(entry.file_name());
        if file_type.is_dir() {
            copy_tree(&entry.path(), &output, overwrite)?;
        } else if file_type.is_file() {
            if output.exists() && !overwrite {
                continue;
            }
            std::fs::copy(entry.path(), output).map_err(|error| {
                ServerError::internal(format!("failed to merge experiment file: {error}"))
            })?;
        } else {
            return Err(ServerError::bad_request(
                "experiment tree contains a link or special file",
            ));
        }
    }
    Ok(())
}

pub(crate) fn recovery_failure<P>(
    message: &str,
    recovery_errors: Vec<String>,
    possible_backups: impl IntoIterator<Item = P>,
    cause: Option<&ServerError>,
) -> ServerError
where
    P: AsRef<Path>,
{
    let cause = cause.map(|error| {
        json!({
            "status": error.status.as_u16(),
            "code": error.code,
            "message": error.message,
            "outcome": error.outcome,
            "details": error.details,
        })
    });
    ServerError::new(
        StatusCode::INTERNAL_SERVER_ERROR,
        "filesystem_recovery_failed",
        format!("{message}: {}", recovery_errors.join("; ")),
    )
    .outcome("unknown")
    .details(json!({
        "recovery_errors": recovery_errors,
        "preserved_paths": existing_paths(possible_backups),
        "cause": cause,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn paths(root: &Path) -> StartRunFiles {
        StartRunFiles {
            working: root.join("experiments/run"),
            completed: root.join("completed/run.eds"),
            working_backup: root.join("experiments/.run.backup"),
            completed_backup: root.join("completed/.run.eds.backup"),
        }
    }

    #[test]
    fn rollback_restores_both_backups() {
        let root = tempfile::tempdir().unwrap();
        let files = paths(root.path());
        std::fs::create_dir_all(&files.working).unwrap();
        std::fs::create_dir_all(files.completed.parent().unwrap()).unwrap();
        std::fs::write(files.working.join("old.txt"), "old working").unwrap();
        std::fs::write(&files.completed, "old completed").unwrap();
        files.prepare().unwrap();
        std::fs::create_dir(&files.working).unwrap();
        std::fs::write(files.working.join("new.txt"), "new working").unwrap();

        assert!(files.rollback().is_empty());
        assert_eq!(
            std::fs::read_to_string(files.working.join("old.txt")).unwrap(),
            "old working"
        );
        assert_eq!(
            std::fs::read_to_string(&files.completed).unwrap(),
            "old completed"
        );
        assert!(!files.working_backup.exists());
        assert!(!files.completed_backup.exists());
    }

    #[test]
    fn merge_keeps_generated_files_and_removes_package_metadata() {
        let root = tempfile::tempdir().unwrap();
        let files = paths(root.path());
        let staged = root.path().join("staged");
        std::fs::create_dir_all(&files.working).unwrap();
        std::fs::create_dir(&staged).unwrap();
        std::fs::write(files.working.join("generated.txt"), "generated").unwrap();
        std::fs::write(files.working.join("overlaid.txt"), "old").unwrap();
        std::fs::write(staged.join("overlaid.txt"), "new").unwrap();
        std::fs::write(staged.join(".qslib-package.zip"), "zip").unwrap();
        std::fs::write(staged.join(".qslib-package.etag"), "etag").unwrap();

        files.merge(&staged).unwrap();

        assert_eq!(
            std::fs::read_to_string(files.working.join("generated.txt")).unwrap(),
            "generated"
        );
        assert_eq!(
            std::fs::read_to_string(files.working.join("overlaid.txt")).unwrap(),
            "new"
        );
        assert!(!files.working.join(".qslib-package.zip").exists());
        assert!(!files.working.join(".qslib-package.etag").exists());
    }
}
