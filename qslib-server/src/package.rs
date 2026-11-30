//! Experiment-package validation and staging.

use std::collections::HashSet;
use std::io::{BufRead, Cursor, Read, Write};
use std::path::{Component, Path, PathBuf};

use axum::body::Bytes;
use qslib_core::protocol_validation::{scpi_from_qsl_xml, ProtocolDefinition, ProtocolSettings};
use serde::Serialize;
use serde_json::json;
use zip::ZipArchive;

use crate::error::ServerError;
use crate::fsutil::existing_paths;
use crate::state::sha256_hex;

pub(crate) const MAX_COMPRESSED: usize = 128 * 1024 * 1024;
const MAX_EXPANDED: u64 = 512 * 1024 * 1024;
const MAX_ENTRIES: usize = 20_000;
const MAX_XML_BYTES: u64 = 16 * 1024 * 1024;
const MAX_XML_DEPTH: usize = 256;
const PROTOCOL_FILES: [&str; 2] = ["tcprotocol.xml", "qsl-tcprotocol.xml"];

/// Directory under the experiments root that holds staged packages.
pub(crate) const STAGING_DIR: &str = ".qslib-staging";
/// Uploaded package bytes, kept inside a staged package directory.
pub(crate) const PACKAGE_FILE: &str = ".qslib-package.zip";
/// ETag of the uploaded package, kept inside a staged package directory.
pub(crate) const PACKAGE_ETAG_FILE: &str = ".qslib-package.etag";

#[derive(Debug, Clone, Serialize)]
pub struct StagedPackage {
    pub name: String,
    pub etag: String,
    pub compressed_size: usize,
    pub expanded_size: u64,
    pub entries: usize,
}

/// `hold` is kept until the blocking work finishes, even if the caller is dropped;
/// pass a lock guard here to keep the lock for the whole write.
pub async fn stage_package<H: Send + 'static>(
    experiments_root: PathBuf,
    name: String,
    body: Bytes,
    hold: H,
) -> Result<StagedPackage, ServerError> {
    validate_experiment_name(&name)?;
    if body.len() > MAX_COMPRESSED {
        return Err(ServerError::bad_request(
            "experiment package exceeds the 128 MiB compressed limit",
        ));
    }
    tokio::task::spawn_blocking(move || {
        let _hold = hold;
        stage_package_blocking(experiments_root, name, body)
    })
    .await
    .map_err(|error| ServerError::internal(format!("package staging task failed: {error}")))?
}

fn stage_package_blocking(
    experiments_root: PathBuf,
    name: String,
    body: Bytes,
) -> Result<StagedPackage, ServerError> {
    std::fs::create_dir_all(&experiments_root).map_err(|error| {
        ServerError::internal(format!("failed to create experiments root: {error}"))
    })?;
    let root = experiments_root.join(STAGING_DIR);
    std::fs::create_dir_all(&root).map_err(|error| {
        ServerError::internal(format!("failed to create staging root: {error}"))
    })?;
    let sequence = uuid::Uuid::new_v4();
    let temp = root.join(format!(".{name}.{sequence}.tmp"));
    let final_path = root.join(&name);
    let backup = root.join(format!(".{name}.{sequence}.old"));
    std::fs::create_dir(&temp).map_err(|error| {
        ServerError::internal(format!("failed to create staging directory: {error}"))
    })?;

    let result = (|| {
        let mut archive = ZipArchive::new(Cursor::new(body.as_ref()))
            .map_err(|error| ServerError::bad_request(format!("invalid ZIP package: {error}")))?;
        if archive.len() > MAX_ENTRIES {
            return Err(ServerError::bad_request(
                "experiment package exceeds the 20,000-entry limit",
            ));
        }
        let mut paths = HashSet::with_capacity(archive.len());
        let mut folded_paths = HashSet::with_capacity(archive.len());
        let mut expanded_size = 0u64;
        let mut has_experiment = false;
        let mut has_protocol = false;
        let mut has_qsl_protocol = false;

        for index in 0..archive.len() {
            let entry = archive
                .by_index(index)
                .map_err(|error| ServerError::bad_request(format!("invalid ZIP entry: {error}")))?;
            let name = entry.name().map_err(|error| {
                ServerError::bad_request(format!("invalid ZIP entry name: {error}"))
            })?;
            let relative = safe_zip_path(&name)?;
            let normalized = relative.to_string_lossy().replace('\\', "/");
            if !paths.insert(normalized.clone()) {
                return Err(ServerError::bad_request(format!(
                    "duplicate ZIP path {normalized:?}"
                )));
            }
            if !folded_paths.insert(normalized.to_ascii_lowercase()) {
                return Err(ServerError::bad_request(format!(
                    "case-conflicting ZIP path {normalized:?}"
                )));
            }
            reject_special_entry(entry.unix_mode(), entry.is_dir(), &normalized)?;
            let remaining = MAX_EXPANDED.saturating_sub(expanded_size);
            if entry.size() > remaining {
                return Err(ServerError::bad_request(
                    "experiment package exceeds the 512 MiB expanded limit",
                ));
            }

            has_experiment |= normalized == "apldbio/sds/experiment.xml";
            has_protocol |= normalized == "apldbio/sds/tcprotocol.xml";
            has_qsl_protocol |= normalized == "apldbio/sds/qsl-tcprotocol.xml";
            let destination = temp.join(&relative);
            if entry.is_dir() {
                std::fs::create_dir_all(&destination).map_err(|error| {
                    ServerError::internal(format!("failed to create package directory: {error}"))
                })?;
                continue;
            }
            if let Some(parent) = destination.parent() {
                std::fs::create_dir_all(parent).map_err(|error| {
                    ServerError::internal(format!("failed to create package parent: {error}"))
                })?;
            }
            let mut output = std::fs::File::create(&destination).map_err(|error| {
                ServerError::internal(format!("failed to create staged file: {error}"))
            })?;
            let copied =
                std::io::copy(&mut entry.take(remaining + 1), &mut output).map_err(|error| {
                    ServerError::bad_request(format!("failed to extract package entry: {error}"))
                })?;
            if copied > remaining {
                return Err(ServerError::bad_request(
                    "experiment package exceeds the 512 MiB expanded limit",
                ));
            }
            expanded_size += copied;
        }
        if !has_experiment || !has_protocol || !has_qsl_protocol {
            return Err(ServerError::bad_request(
                "package must contain apldbio/sds/experiment.xml, apldbio/sds/tcprotocol.xml, and apldbio/sds/qsl-tcprotocol.xml",
            ));
        }

        let experiment_path = find_required_file(&temp, "experiment.xml")?;
        validate_xml_file(&experiment_path, "experiment.xml")?;
        let protocol_path = find_required_file(&temp, "tcprotocol.xml")?;
        validate_xml_file(&protocol_path, "tcprotocol.xml")?;
        let qsl_protocol_path = find_required_file(&temp, "qsl-tcprotocol.xml")?;
        read_exact_protocol(&qsl_protocol_path)?;
        let etag = etag_for_package(&body);
        let mut package_file = std::fs::File::create(temp.join(PACKAGE_FILE))
            .map_err(|error| ServerError::internal(format!("failed to store package: {error}")))?;
        package_file
            .write_all(&body)
            .map_err(|error| ServerError::internal(format!("failed to store package: {error}")))?;
        std::fs::write(temp.join(PACKAGE_ETAG_FILE), etag.as_bytes()).map_err(|error| {
            ServerError::internal(format!("failed to store package ETag: {error}"))
        })?;

        install_staged_package(&temp, &final_path, &backup)?;
        Ok(StagedPackage {
            name,
            etag,
            compressed_size: body.len(),
            expanded_size,
            entries: archive.len(),
        })
    })();

    if result.is_err() {
        let _ = std::fs::remove_dir_all(&temp);
    }
    result
}

fn install_staged_package(
    temp: &Path,
    final_path: &Path,
    backup: &Path,
) -> Result<(), ServerError> {
    install_staged_package_with(
        temp,
        final_path,
        backup,
        |from, to| std::fs::rename(from, to),
        |path| std::fs::remove_dir_all(path),
    )
}

fn install_staged_package_with<R, D>(
    temp: &Path,
    final_path: &Path,
    backup: &Path,
    mut rename: R,
    mut remove_backup: D,
) -> Result<(), ServerError>
where
    R: FnMut(&Path, &Path) -> std::io::Result<()>,
    D: FnMut(&Path) -> std::io::Result<()>,
{
    let had_previous = final_path.exists();
    if had_previous {
        rename(final_path, backup).map_err(|error| {
            ServerError::internal(format!(
                "failed to preserve previous staged package: {error}"
            ))
        })?;
    }

    if let Err(install_error) = rename(temp, final_path) {
        if !had_previous {
            return Err(ServerError::internal(format!(
                "failed to atomically stage package: {install_error}"
            )));
        }
        return match rename(backup, final_path) {
            Ok(()) => Err(ServerError::internal(format!(
                "failed to atomically stage package: {install_error}"
            ))
            .details(json!({"filesystem_restored": true}))),
            Err(restore_error) => {
                let rollback_error =
                    format!("failed to restore previous staged package: {restore_error}");
                Err(ServerError::internal(format!(
                    "failed to atomically stage package: {install_error}; {rollback_error}"
                ))
                .outcome("unknown")
                .details(json!({
                    "filesystem_restored": false,
                    "rollback_errors": [rollback_error],
                    "preserved_paths": existing_paths([backup]),
                })))
            }
        };
    }

    if had_previous {
        if let Err(cleanup_error) = remove_backup(backup) {
            if cleanup_error.kind() != std::io::ErrorKind::NotFound {
                return Err(ServerError::internal(format!(
                    "staged package installed but previous-package cleanup failed: {cleanup_error}"
                ))
                .outcome("unknown")
                .details(json!({
                    "filesystem_installed": true,
                    "installed_path": final_path.display().to_string(),
                    "cleanup_errors": [cleanup_error.to_string()],
                    "preserved_paths": existing_paths([backup]),
                })));
            }
        }
    }
    Ok(())
}

/// ETag of an uploaded package; a run start must quote it exactly.
pub(crate) fn etag_for_package(bytes: &[u8]) -> String {
    format!("\"sha256{}\"", sha256_hex(bytes))
}

pub fn staged_path(experiments_root: &Path, name: &str) -> Result<PathBuf, ServerError> {
    validate_experiment_name(name)?;
    Ok(experiments_root.join(STAGING_DIR).join(name))
}

#[cfg(test)]
pub fn read_package(experiments_root: &Path, name: &str) -> Result<(Vec<u8>, String), ServerError> {
    let root = staged_path(experiments_root, name)?;
    let bytes = std::fs::read(root.join(PACKAGE_FILE))
        .map_err(|_| ServerError::not_found("staged experiment package not found"))?;
    let etag = std::fs::read_to_string(root.join(PACKAGE_ETAG_FILE))
        .map_err(|_| ServerError::not_found("staged experiment package ETag not found"))?;
    Ok((bytes, etag))
}

pub fn package_etag(experiments_root: &Path, name: &str) -> Result<String, ServerError> {
    let root = staged_path(experiments_root, name)?;
    std::fs::read_to_string(root.join(PACKAGE_ETAG_FILE))
        .map(|value| value.trim().to_string())
        .map_err(|_| ServerError::not_found("staged experiment package not found"))
}

pub fn delete_staged_package(
    experiments_root: &Path,
    name: &str,
    expected_etag: &str,
) -> Result<(), ServerError> {
    let root = staged_path(experiments_root, name)?;
    let actual = package_etag(experiments_root, name)?;
    if expected_etag != actual {
        return Err(ServerError::conflict(format!(
            "package ETag mismatch: current value is {actual}"
        )));
    }
    std::fs::remove_dir_all(&root)
        .map_err(|error| ServerError::internal(format!("failed to delete staged package: {error}")))
}

pub fn load_protocol(
    experiments_root: &Path,
    name: &str,
) -> Result<(ProtocolSettings, String), ServerError> {
    let root = staged_path(experiments_root, name)?;
    let qsl_path = find_required_file(&root, "qsl-tcprotocol.xml").map_err(|_| {
        ServerError::bad_request(
            "package has no exact qsl-tcprotocol.xml protocol; refusing lossy conversion",
        )
    })?;
    read_exact_protocol(&qsl_path)
}

fn read_exact_protocol(path: &Path) -> Result<(ProtocolSettings, String), ServerError> {
    validate_xml_file(path, "qsl-tcprotocol.xml")?;
    let xml = std::fs::read_to_string(path)
        .map_err(|error| ServerError::bad_request(format!("cannot read protocol: {error}")))?;
    let scpi = scpi_from_qsl_xml(&xml)
        .ok_or_else(|| ServerError::bad_request("qsl-tcprotocol.xml has no QSLib definition"))?;
    let definition = ProtocolDefinition::new(scpi.clone()).map_err(|error| {
        ServerError::bad_request(format!("unsafe qsl-tcprotocol.xml protocol: {error}"))
    })?;
    let settings = definition.settings().clone();
    Ok((settings, scpi))
}

pub(crate) struct PreparedProtocolFiles {
    root: PathBuf,
    staging: PathBuf,
    had_original: [bool; PROTOCOL_FILES.len()],
}

impl PreparedProtocolFiles {
    pub(crate) fn prepare(
        root: &Path,
        tcprotocol_xml: &[u8],
        qsl_tcprotocol_xml: &[u8],
    ) -> Result<Self, ServerError> {
        let staging = root.join(format!(".qslib-protocol-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&staging).map_err(|error| {
            ServerError::internal(format!("failed to stage protocol files: {error}"))
        })?;
        let mut update = Self {
            root: root.to_path_buf(),
            staging,
            had_original: [false; PROTOCOL_FILES.len()],
        };
        for (index, contents) in [tcprotocol_xml, qsl_tcprotocol_xml].into_iter().enumerate() {
            update.prepare_file(index, contents)?;
        }
        Ok(update)
    }

    fn prepare_file(&mut self, index: usize, contents: &[u8]) -> Result<(), ServerError> {
        let target = self.root.join(PROTOCOL_FILES[index]);
        match std::fs::symlink_metadata(&target) {
            Ok(metadata) if !metadata.file_type().is_file() => {
                return Err(ServerError::internal(format!(
                    "{} is not a regular file",
                    PROTOCOL_FILES[index]
                )))
            }
            Ok(_) => {
                std::fs::copy(&target, self.old_path(index)).map_err(|error| {
                    ServerError::internal(format!(
                        "failed to back up {}: {error}",
                        PROTOCOL_FILES[index]
                    ))
                })?;
                self.had_original[index] = true;
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(ServerError::internal(format!(
                    "failed to inspect {}: {error}",
                    PROTOCOL_FILES[index]
                )))
            }
        }
        std::fs::write(self.new_path(index), contents).map_err(|error| {
            ServerError::internal(format!(
                "failed to stage {}: {error}",
                PROTOCOL_FILES[index]
            ))
        })
    }

    pub(crate) fn install_after_live(self) -> Result<(), ServerError> {
        for (index, name) in PROTOCOL_FILES.iter().enumerate() {
            if let Err(error) = std::fs::rename(self.new_path(index), self.root.join(name)) {
                let rollback_errors = self.restore(index);
                let restored = rollback_errors.is_empty();
                let mut message = format!("failed to install {name}: {error}");
                if !restored {
                    message.push_str("; filesystem rollback failed");
                }
                return Err(ServerError::internal(message)
                    .outcome("unknown")
                    .details(json!({
                        "filesystem_restored": restored,
                        "rollback_errors": rollback_errors,
                    })));
            }
        }
        Ok(())
    }

    fn restore(&self, installed: usize) -> Vec<String> {
        let mut errors = Vec::new();
        for index in (0..installed).rev() {
            let target = self.root.join(PROTOCOL_FILES[index]);
            let result = if self.had_original[index] {
                std::fs::rename(self.old_path(index), &target)
            } else {
                std::fs::remove_file(&target)
            };
            if let Err(error) = result {
                errors.push(format!("{}: {error}", PROTOCOL_FILES[index]));
            }
        }
        errors
    }

    fn new_path(&self, index: usize) -> PathBuf {
        self.staging.join(format!("{index}.new"))
    }

    fn old_path(&self, index: usize) -> PathBuf {
        self.staging.join(format!("{index}.old"))
    }
}

impl Drop for PreparedProtocolFiles {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.staging);
    }
}

pub(crate) fn validate_experiment_name(name: &str) -> Result<(), ServerError> {
    if name.is_empty()
        || name.len() > 128
        || name.starts_with('.')
        || name.contains(['/', '\\', '\0'])
        || !name
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || " _-.()".contains(character))
    {
        return Err(ServerError::bad_request("invalid experiment name"));
    }
    Ok(())
}

fn safe_zip_path(name: &str) -> Result<PathBuf, ServerError> {
    if name.is_empty() || name.contains('\\') || name.contains('\0') {
        return Err(ServerError::bad_request(format!(
            "unsafe ZIP path {name:?}"
        )));
    }
    let path = Path::new(name);
    let mut safe = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Normal(value) => safe.push(value),
            Component::CurDir => {}
            _ => {
                return Err(ServerError::bad_request(format!(
                    "unsafe ZIP path {name:?}"
                )))
            }
        }
    }
    if safe.as_os_str().is_empty() {
        return Err(ServerError::bad_request(format!(
            "unsafe ZIP path {name:?}"
        )));
    }
    Ok(safe)
}

fn reject_special_entry(mode: Option<u32>, directory: bool, name: &str) -> Result<(), ServerError> {
    let Some(mode) = mode else {
        return Ok(());
    };
    let kind = mode & 0o170000;
    let allowed = kind == 0 || kind == 0o100000 || (directory && kind == 0o040000);
    if !allowed {
        return Err(ServerError::bad_request(format!(
            "ZIP entry {name:?} is a link, device, or other special file"
        )));
    }
    Ok(())
}

fn find_required_file(root: &Path, name: &str) -> Result<PathBuf, ServerError> {
    let candidate = root.join("apldbio/sds").join(name);
    if candidate.is_file() {
        return Ok(candidate);
    }
    Err(ServerError::bad_request(format!(
        "package is missing {name}"
    )))
}

fn validate_xml_file(path: &Path, display_name: &str) -> Result<(), ServerError> {
    let size = std::fs::metadata(path)
        .map_err(|error| {
            ServerError::bad_request(format!("cannot inspect {display_name}: {error}"))
        })?
        .len();
    if size > MAX_XML_BYTES {
        return Err(ServerError::bad_request(format!(
            "{display_name} exceeds the {MAX_XML_BYTES} byte limit"
        )));
    }
    let reader = quick_xml::Reader::from_file(path).map_err(|error| {
        ServerError::bad_request(format!("cannot read {display_name}: {error}"))
    })?;
    validate_xml_reader(reader, display_name)
}

pub(crate) fn validate_xml_document(xml: &str, display_name: &str) -> Result<(), ServerError> {
    if xml.len() as u64 > MAX_XML_BYTES {
        return Err(ServerError::bad_request(format!(
            "{display_name} exceeds the {MAX_XML_BYTES} byte limit"
        )));
    }
    validate_xml_reader(quick_xml::Reader::from_str(xml), display_name)
}

fn validate_xml_reader<R: BufRead>(
    mut reader: quick_xml::Reader<R>,
    display_name: &str,
) -> Result<(), ServerError> {
    let mut buffer = Vec::new();
    let mut elements: Vec<Vec<u8>> = Vec::new();
    let mut root_seen = false;
    let mut root_closed = false;
    loop {
        match reader.read_event_into(&mut buffer) {
            Ok(quick_xml::events::Event::Start(event)) => {
                if elements.is_empty() {
                    if root_seen || root_closed {
                        return Err(ServerError::bad_request(format!(
                            "invalid {display_name}: multiple root elements"
                        )));
                    }
                    root_seen = true;
                }
                if elements.len() >= MAX_XML_DEPTH {
                    return Err(ServerError::bad_request(format!(
                        "invalid {display_name}: nesting exceeds {MAX_XML_DEPTH} elements"
                    )));
                }
                elements.push(event.name().as_ref().to_vec());
                buffer.clear();
            }
            Ok(quick_xml::events::Event::Empty(_)) => {
                if elements.len() >= MAX_XML_DEPTH {
                    return Err(ServerError::bad_request(format!(
                        "invalid {display_name}: nesting exceeds {MAX_XML_DEPTH} elements"
                    )));
                }
                if elements.is_empty() {
                    if root_seen || root_closed {
                        return Err(ServerError::bad_request(format!(
                            "invalid {display_name}: multiple root elements"
                        )));
                    }
                    root_seen = true;
                    root_closed = true;
                }
                buffer.clear();
            }
            Ok(quick_xml::events::Event::End(event)) => {
                let Some(expected) = elements.pop() else {
                    return Err(ServerError::bad_request(format!(
                        "invalid {display_name}: unexpected closing element"
                    )));
                };
                if expected != event.name().as_ref() {
                    return Err(ServerError::bad_request(format!(
                        "invalid {display_name}: mismatched closing element"
                    )));
                }
                if elements.is_empty() {
                    root_closed = true;
                }
                buffer.clear();
            }
            Ok(quick_xml::events::Event::Text(event)) if elements.is_empty() => {
                let bytes: &[u8] = event.as_ref();
                if bytes.iter().any(|byte| !byte.is_ascii_whitespace()) {
                    return Err(ServerError::bad_request(format!(
                        "invalid {display_name}: text outside the root element"
                    )));
                }
                buffer.clear();
            }
            Ok(quick_xml::events::Event::CData(event)) if elements.is_empty() => {
                let bytes: &[u8] = event.as_ref();
                if bytes.iter().any(|byte| !byte.is_ascii_whitespace()) {
                    return Err(ServerError::bad_request(format!(
                        "invalid {display_name}: data outside the root element"
                    )));
                }
                buffer.clear();
            }
            Ok(quick_xml::events::Event::DocType(_)) => {
                return Err(ServerError::bad_request(format!(
                    "invalid {display_name}: document types are not allowed"
                )));
            }
            Ok(quick_xml::events::Event::Eof)
                if root_seen && root_closed && elements.is_empty() =>
            {
                return Ok(());
            }
            Ok(quick_xml::events::Event::Eof) => {
                return Err(ServerError::bad_request(format!(
                    "invalid {display_name}: incomplete XML document"
                )));
            }
            Ok(_) => buffer.clear(),
            Err(error) => {
                return Err(ServerError::bad_request(format!(
                    "invalid {display_name}: {error}"
                )))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PROTOCOL: &str = r#"<TCProtocol><ProtocolName>demo</ProtocolName><SampleVolume>20</SampleVolume><RunMode>Standard</RunMode><TCStage><NumOfRepetitions>1</NumOfRepetitions><TCStep><CollectionFlag>0</CollectionFlag><Temperature>60</Temperature><HoldTime>10</HoldTime></TCStep></TCStage></TCProtocol>"#;
    const QSL_PROTOCOL: &str = r#"<QSTCProtocol><QSLibProtocolCommand>PROT -volume=20 -runmode=standard demo &lt;multiline.protocol&gt;
	STAGE 1 S &lt;multiline.stage&gt;
		STEP 1 &lt;multiline.step&gt;
			RAMP 60
			HOLD 10
		&lt;/multiline.step&gt;
	&lt;/multiline.stage&gt;
&lt;/multiline.protocol&gt;</QSLibProtocolCommand></QSTCProtocol>"#;

    fn archive(entries: &[(&str, &str)]) -> Bytes {
        let cursor = Cursor::new(Vec::new());
        let mut writer = zip::ZipWriter::new(cursor);
        for (name, contents) in entries {
            writer
                .start_file(*name, zip::write::SimpleFileOptions::default())
                .unwrap();
            writer.write_all(contents.as_bytes()).unwrap();
        }
        Bytes::from(writer.finish().unwrap().into_inner())
    }

    #[test]
    fn traversal_and_windows_paths_are_rejected() {
        assert!(safe_zip_path("../escape").is_err());
        assert!(safe_zip_path("a/../../escape").is_err());
        assert!(safe_zip_path("/absolute").is_err());
        assert!(safe_zip_path("a\\b").is_err());
    }

    #[test]
    fn special_unix_types_are_rejected() {
        assert!(reject_special_entry(Some(0o120777), false, "link").is_err());
        assert!(reject_special_entry(Some(0o060600), false, "device").is_err());
        assert!(reject_special_entry(Some(0o100644), false, "file").is_ok());
    }

    #[test]
    fn xml_size_and_depth_are_bounded() {
        let depth = MAX_XML_DEPTH + 1;
        let nested = format!("{}{}", "<x>".repeat(depth), "</x>".repeat(depth));
        let error = validate_xml_document(&nested, "nested.xml").unwrap_err();
        assert!(error.message.contains("nesting exceeds"));

        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("large.xml");
        let file = std::fs::File::create(&path).unwrap();
        file.set_len(MAX_XML_BYTES + 1).unwrap();
        let error = validate_xml_file(&path, "large.xml").unwrap_err();
        assert!(error.message.contains("byte limit"));
    }

    #[test]
    fn valid_package_is_staged_atomically() {
        let root = tempfile::tempdir().unwrap();
        let bytes = archive(&[
            ("apldbio/sds/experiment.xml", "<Experiment/>"),
            ("apldbio/sds/tcprotocol.xml", PROTOCOL),
            ("apldbio/sds/qsl-tcprotocol.xml", QSL_PROTOCOL),
        ]);
        let staged =
            stage_package_blocking(root.path().to_path_buf(), "demo".into(), bytes).unwrap();
        assert_eq!(staged.entries, 3);
        assert!(root
            .path()
            .join(".qslib-staging/demo/apldbio/sds/tcprotocol.xml")
            .is_file());
    }

    #[test]
    fn failed_install_and_restore_reports_the_preserved_backup() {
        let root = tempfile::tempdir().unwrap();
        let temp = root.path().join("new");
        let final_path = root.path().join("current");
        let backup = root.path().join("backup");
        std::fs::create_dir(&temp).unwrap();
        std::fs::write(temp.join("marker"), b"new").unwrap();
        std::fs::create_dir(&final_path).unwrap();
        std::fs::write(final_path.join("marker"), b"old").unwrap();
        let mut rename_calls = 0;

        let error = install_staged_package_with(
            &temp,
            &final_path,
            &backup,
            |from, to| {
                rename_calls += 1;
                match rename_calls {
                    1 => std::fs::rename(from, to),
                    2 => Err(std::io::Error::other("injected install failure")),
                    3 => Err(std::io::Error::other("injected restore failure")),
                    _ => unreachable!(),
                }
            },
            |_| unreachable!(),
        )
        .unwrap_err();

        assert_eq!(error.outcome, "unknown");
        let details = error.details.unwrap();
        assert_eq!(details["filesystem_restored"], false);
        assert!(details["rollback_errors"][0]
            .as_str()
            .unwrap()
            .contains("injected restore failure"));
        assert_eq!(details["preserved_paths"][0], backup.display().to_string());
        assert!(!final_path.exists());
        assert_eq!(std::fs::read(backup.join("marker")).unwrap(), b"old");
        assert_eq!(std::fs::read(temp.join("marker")).unwrap(), b"new");
    }

    #[test]
    fn failed_backup_cleanup_reports_the_installed_and_preserved_paths() {
        let root = tempfile::tempdir().unwrap();
        let temp = root.path().join("new");
        let final_path = root.path().join("current");
        let backup = root.path().join("backup");
        std::fs::create_dir(&temp).unwrap();
        std::fs::write(temp.join("marker"), b"new").unwrap();
        std::fs::create_dir(&final_path).unwrap();
        std::fs::write(final_path.join("marker"), b"old").unwrap();

        let error = install_staged_package_with(
            &temp,
            &final_path,
            &backup,
            |from, to| std::fs::rename(from, to),
            |_| Err(std::io::Error::other("injected cleanup failure")),
        )
        .unwrap_err();

        assert_eq!(error.outcome, "unknown");
        let details = error.details.unwrap();
        assert_eq!(details["filesystem_installed"], true);
        assert_eq!(details["installed_path"], final_path.display().to_string());
        assert!(details["cleanup_errors"][0]
            .as_str()
            .unwrap()
            .contains("injected cleanup failure"));
        assert_eq!(details["preserved_paths"][0], backup.display().to_string());
        assert_eq!(std::fs::read(final_path.join("marker")).unwrap(), b"new");
        assert_eq!(std::fs::read(backup.join("marker")).unwrap(), b"old");
        assert!(!temp.exists());
    }

    #[test]
    fn lossless_qsl_protocol_precedes_approximate_display_xml() {
        let root = tempfile::tempdir().unwrap();
        let display = r#"<TCProtocol><ProtocolName>wrong_display</ProtocolName><CollectionProfile><CollectionCondition><FilterSet Emission="mm4" Excitation="xquant"/></CollectionCondition></CollectionProfile></TCProtocol>"#;
        let qsl = r#"<QSTCProtocol><QSLibProtocolCommand>PROT -volume=12 -runmode=fast exact_qsl &lt;multiline.protocol&gt;
	STAGE 1 S &lt;multiline.stage&gt;
		STEP 1 &lt;multiline.step&gt;
			RAMP 25
			HOLD 60
		&lt;/multiline.step&gt;
	&lt;/multiline.stage&gt;
&lt;/multiline.protocol&gt;</QSLibProtocolCommand></QSTCProtocol>"#;
        let bytes = archive(&[
            ("apldbio/sds/experiment.xml", "<Experiment/>"),
            ("apldbio/sds/tcprotocol.xml", display),
            ("apldbio/sds/qsl-tcprotocol.xml", qsl),
        ]);
        stage_package_blocking(root.path().to_path_buf(), "demo".into(), bytes).unwrap();

        let (settings, scpi) = load_protocol(root.path(), "demo").unwrap();

        assert_eq!(settings.name, "exact_qsl");
        assert_eq!(settings.sample_volume, 12.0);
        assert_eq!(settings.run_mode, "fast");
        assert!(scpi.contains("exact_qsl"));
        assert!(!scpi.contains("wrong_display"));
    }

    #[test]
    fn staging_requires_an_exact_qsl_protocol() {
        let root = tempfile::tempdir().unwrap();
        let bytes = archive(&[
            ("apldbio/sds/experiment.xml", "<Experiment/>"),
            ("apldbio/sds/tcprotocol.xml", PROTOCOL),
        ]);
        let error =
            stage_package_blocking(root.path().to_path_buf(), "demo".into(), bytes).unwrap_err();
        assert!(error.message.contains("qsl-tcprotocol.xml"));
    }

    #[test]
    fn root_level_required_files_are_rejected() {
        let root = tempfile::tempdir().unwrap();
        let bytes = archive(&[
            ("experiment.xml", "<Experiment/>"),
            ("tcprotocol.xml", PROTOCOL),
            ("qsl-tcprotocol.xml", QSL_PROTOCOL),
        ]);

        let error =
            stage_package_blocking(root.path().to_path_buf(), "demo".into(), bytes).unwrap_err();

        assert!(error.message.contains("apldbio/sds/experiment.xml"));
        assert!(!root.path().join(".qslib-staging/demo").exists());
    }

    #[test]
    fn staging_rejects_an_invalid_qsl_protocol() {
        let root = tempfile::tempdir().unwrap();
        let bytes = archive(&[
            ("apldbio/sds/experiment.xml", "<Experiment/>"),
            ("apldbio/sds/tcprotocol.xml", PROTOCOL),
            (
                "apldbio/sds/qsl-tcprotocol.xml",
                "<QSTCProtocol><QSLibProtocolCommand>POW ON</QSLibProtocolCommand></QSTCProtocol>",
            ),
        ]);
        let error =
            stage_package_blocking(root.path().to_path_buf(), "demo".into(), bytes).unwrap_err();
        assert!(error.message.contains("unsafe qsl-tcprotocol.xml"));
    }

    #[test]
    fn duplicate_case_and_malformed_required_xml_are_rejected() {
        let root = tempfile::tempdir().unwrap();
        let case_conflict = archive(&[
            ("experiment.xml", "<Experiment/>"),
            ("Experiment.xml", "<Experiment/>"),
            ("tcprotocol.xml", PROTOCOL),
        ]);
        assert!(
            stage_package_blocking(root.path().to_path_buf(), "case".into(), case_conflict)
                .is_err()
        );

        let malformed = archive(&[
            ("experiment.xml", "<Experiment>"),
            ("tcprotocol.xml", PROTOCOL),
        ]);
        assert!(
            stage_package_blocking(root.path().to_path_buf(), "malformed".into(), malformed)
                .is_err()
        );
    }

    #[test]
    fn protocol_file_install_restores_the_previous_files_on_failure() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("tcprotocol.xml"), b"old display").unwrap();
        std::fs::write(root.path().join("qsl-tcprotocol.xml"), b"old exact").unwrap();
        let update =
            PreparedProtocolFiles::prepare(root.path(), b"new display", b"new exact").unwrap();
        std::fs::remove_file(update.new_path(1)).unwrap();

        let error = update.install_after_live().unwrap_err();

        assert_eq!(error.outcome, "unknown");
        assert_eq!(error.details.as_ref().unwrap()["filesystem_restored"], true);
        assert_eq!(
            std::fs::read(root.path().join("tcprotocol.xml")).unwrap(),
            b"old display"
        );
        assert_eq!(
            std::fs::read(root.path().join("qsl-tcprotocol.xml")).unwrap(),
            b"old exact"
        );
    }
}
