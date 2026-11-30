use std::path::Path;

pub(crate) fn restore_path_checked(backup: &Path, destination: &Path) -> Result<(), String> {
    if !path_present(backup).map_err(|error| {
        format!(
            "failed to inspect backup {} before restoration: {error}",
            backup.display()
        )
    })? {
        return Ok(());
    }
    remove_path_raw(destination).map_err(|error| {
        format!(
            "failed to prepare restoration destination {}: {error}",
            destination.display()
        )
    })?;
    std::fs::rename(backup, destination).map_err(|error| {
        format!(
            "failed to rename backup {} to {}: {error}",
            backup.display(),
            destination.display()
        )
    })
}

pub(crate) fn path_present(path: &Path) -> std::io::Result<bool> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

pub(crate) fn remove_path_raw(path: &Path) -> std::io::Result<()> {
    let metadata = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    if metadata.file_type().is_dir() {
        std::fs::remove_dir_all(path)
    } else {
        std::fs::remove_file(path)
    }
}

pub(crate) fn remove_paths_checked<'a, P>(
    paths: impl IntoIterator<Item = (P, &'a str)>,
) -> Vec<String>
where
    P: AsRef<Path>,
{
    paths
        .into_iter()
        .filter_map(|(path, description)| {
            let path = path.as_ref();
            remove_path_raw(path)
                .err()
                .map(|error| format!("failed to remove {description} {}: {error}", path.display()))
        })
        .collect()
}

pub(crate) fn existing_paths<P>(paths: impl IntoIterator<Item = P>) -> Vec<String>
where
    P: AsRef<Path>,
{
    paths
        .into_iter()
        .filter_map(|path| {
            let path = path.as_ref();
            path_present(path)
                .unwrap_or(true)
                .then(|| path.display().to_string())
        })
        .collect()
}
