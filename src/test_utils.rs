/// Check whether tests/data/tiff-collection.eds is available for testing.
///
/// Returns `Some(path)` if the file exists and appears to be a real EDS file
/// (not a Git LFS pointer). Returns `None` otherwise, allowing tests to skip
/// gracefully in environments where git-lfs has not fetched the file.
///
/// If `QSLIB_REQUIRE_TIFF_EDS=1` is set, a missing file is a panic instead.
pub fn tiff_eds_path_if_available() -> Option<std::path::PathBuf> {
    let path =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/data/tiff-collection.eds");
    // LFS pointer files are ~130 bytes; the real EDS is ~4 MB.
    let available = std::fs::metadata(&path).is_ok_and(|m| m.len() >= 4096);
    if available {
        return Some(path);
    }
    if std::env::var_os("QSLIB_REQUIRE_TIFF_EDS").is_some_and(|v| v == "1") {
        panic!(
            "{} is missing or is a Git LFS pointer, and QSLIB_REQUIRE_TIFF_EDS=1 is set",
            path.display()
        );
    }
    None
}

/// Convenience macro: call at the top of a test function to skip if
/// tests/data/tiff-collection.eds is not available.
///
/// Usage:
/// ```ignore
/// #[test]
/// fn test_something() {
///     let eds_path = require_tiff_eds!();
///     // ... use eds_path ...
/// }
/// ```
macro_rules! require_tiff_eds {
    () => {
        match crate::test_utils::tiff_eds_path_if_available() {
            Some(p) => p,
            None => {
                eprintln!(
                    "Skipping {}: tests/data/tiff-collection.eds not available (git-lfs not fetched?)",
                    module_path!()
                );
                return;
            }
        }
    };
}

pub(crate) use require_tiff_eds;
