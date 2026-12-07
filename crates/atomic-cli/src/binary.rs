//! Choosing and integrity-checking the binary that `ship`/`submit` act on.

use std::fs;
use std::path::{Path, PathBuf};

use crate::{CliError, Result};

/// Executables directly inside `dir`, skipping build artefacts, sorted by name.
fn executables_in(dir: &Path) -> Result<Vec<PathBuf>> {
    if !dir.exists() {
        return Err(CliError::DirectoryNotFound(dir.to_path_buf()));
    }
    let mut found = Vec::new();
    for entry in fs::read_dir(dir)?.flatten() {
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let ext = path.extension().and_then(|e| e.to_str()).unwrap_or("");
        if matches!(ext, "d" | "rlib" | "rmeta" | "pdb" | "so" | "dylib" | "dll") {
            continue;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let executable = entry
                .metadata()
                .map(|m| m.permissions().mode() & 0o111 != 0)
                .unwrap_or(false);
            if executable {
                found.push(path);
            }
        }
        #[cfg(not(unix))]
        if ext == "exe" || ext.is_empty() {
            found.push(path);
        }
    }
    found.sort();
    Ok(found)
}

/// Pick the binary to ship or run from a cargo output directory.
///
/// `name` selects explicitly: a bare file name inside `dir`, or a path. Without it the
/// directory must hold exactly one executable; several is an error rather than a guess
/// based on `read_dir` order.
pub(crate) fn find_binary(dir: &Path, name: Option<&str>) -> Result<PathBuf> {
    if let Some(name) = name {
        let candidate = if name.contains(std::path::MAIN_SEPARATOR) || name.contains('/') {
            PathBuf::from(name)
        } else {
            dir.join(name)
        };
        return if candidate.is_file() {
            Ok(candidate)
        } else {
            Err(CliError::BinaryNotFound(candidate))
        };
    }

    let mut found = executables_in(dir)?;
    match found.len() {
        0 => Err(CliError::NoBinaryFound(dir.to_path_buf())),
        1 => Ok(found.remove(0)),
        _ => Err(CliError::AmbiguousBinary {
            dir: dir.to_path_buf(),
            candidates: found
                .iter()
                .filter_map(|p| p.file_name()?.to_str())
                .collect::<Vec<_>>()
                .join(", "),
        }),
    }
}

/// Refuse a local binary whose hash differs from the one the user pinned or the one
/// recorded when the workers were shipped.
pub(crate) fn require_sha256(path: &Path, expected: &str, got: &str) -> Result<()> {
    if expected.eq_ignore_ascii_case(got) {
        return Ok(());
    }
    Err(CliError::LocalSha256Mismatch {
        path: path.to_path_buf(),
        expected: expected.to_ascii_lowercase(),
        got: got.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write_exe(dir: &Path, name: &str) -> PathBuf {
        let path = dir.join(name);
        fs::write(&path, b"#!/bin/sh\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
        }
        path
    }

    #[test]
    fn test_single_binary_found() {
        let dir = tempfile::tempdir().unwrap();
        let exe = write_exe(dir.path(), "app");
        fs::write(dir.path().join("app.d"), b"deps").unwrap();
        assert_eq!(find_binary(dir.path(), None).unwrap(), exe);
    }

    #[test]
    fn test_ambiguous_binary_errors() {
        let dir = tempfile::tempdir().unwrap();
        write_exe(dir.path(), "alpha");
        write_exe(dir.path(), "beta");
        let err = find_binary(dir.path(), None).unwrap_err();
        match err {
            CliError::AmbiguousBinary { candidates, .. } => {
                assert_eq!(candidates, "alpha, beta");
            }
            other => panic!("unexpected error: {other}"),
        }
    }

    #[test]
    fn test_explicit_name_selects() {
        let dir = tempfile::tempdir().unwrap();
        write_exe(dir.path(), "alpha");
        let beta = write_exe(dir.path(), "beta");
        assert_eq!(find_binary(dir.path(), Some("beta")).unwrap(), beta);
    }

    #[test]
    fn test_explicit_path_selects() {
        let dir = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        let exe = write_exe(other.path(), "custom");
        let got = find_binary(dir.path(), Some(exe.to_str().unwrap())).unwrap();
        assert_eq!(got, exe);
    }

    #[test]
    fn test_explicit_missing_errors() {
        let dir = tempfile::tempdir().unwrap();
        let err = find_binary(dir.path(), Some("nope")).unwrap_err();
        assert!(matches!(err, CliError::BinaryNotFound(_)));
    }

    #[test]
    fn test_empty_dir_errors() {
        let dir = tempfile::tempdir().unwrap();
        let err = find_binary(dir.path(), None).unwrap_err();
        assert!(matches!(err, CliError::NoBinaryFound(_)));
    }

    #[test]
    fn test_sha_mismatch_refused() {
        let err = require_sha256(Path::new("app"), "aa", "bb").unwrap_err();
        assert!(matches!(err, CliError::LocalSha256Mismatch { .. }));
    }

    #[test]
    fn test_sha_match_case_insensitive() {
        require_sha256(Path::new("app"), "AB12", "ab12").unwrap();
    }
}
