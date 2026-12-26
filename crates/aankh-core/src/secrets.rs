use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use thiserror::Error;

#[derive(Debug, Error)]
pub enum SecretsError {
    #[error("read env file {path}: {source}")]
    Read { path: PathBuf, source: std::io::Error },
    #[error("env file {path} line {line}: expected KEY=VALUE")]
    BadLine { path: PathBuf, line: usize },
}

pub type Result<T, E = SecretsError> = std::result::Result<T, E>;

pub fn load(path: &Path) -> Result<BTreeMap<String, String>> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeMap::new()),
        Err(source) => {
            return Err(SecretsError::Read {
                path: path.to_path_buf(),
                source,
            });
        }
    };
    let mut secrets = BTreeMap::new();
    for (index, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (key, value) = line.split_once('=').ok_or_else(|| SecretsError::BadLine {
            path: path.to_path_buf(),
            line: index + 1,
        })?;
        let key = key.trim();
        if key.is_empty() {
            return Err(SecretsError::BadLine {
                path: path.to_path_buf(),
                line: index + 1,
            });
        }
        secrets.insert(key.to_owned(), value.trim().to_owned());
    }
    Ok(secrets)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("aankh-core-secrets-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let created = std::fs::create_dir_all(&dir);
        assert!(created.is_ok(), "create {}: {created:?}", dir.display());
        dir
    }

    fn write_env(dir: &Path, contents: &str) -> PathBuf {
        let path = dir.join("aankh.env");
        let written = std::fs::write(&path, contents);
        assert!(written.is_ok(), "write {}: {written:?}", path.display());
        path
    }

    #[test]
    fn parses_pairs_skipping_comments_and_blanks() {
        let dir = scratch_dir("pairs");
        let path = write_env(&dir, "# aankh secrets\n\nTOKEN=abc123\nEMPTY=\nSPACED = value with spaces \n");
        let loaded = load(&path);
        assert!(loaded.is_ok(), "{loaded:?}");
        let Ok(secrets) = loaded else { return };
        assert_eq!(secrets.get("TOKEN").map(String::as_str), Some("abc123"));
        assert_eq!(secrets.get("EMPTY").map(String::as_str), Some(""));
        assert_eq!(secrets.get("SPACED").map(String::as_str), Some("value with spaces"));
        assert_eq!(secrets.len(), 3);
    }

    #[test]
    fn missing_file_is_empty() {
        let dir = scratch_dir("missing");
        let loaded = load(&dir.join("absent.env"));
        assert!(loaded.is_ok(), "{loaded:?}");
        let Ok(secrets) = loaded else { return };
        assert!(secrets.is_empty());
    }

    #[test]
    fn bad_line_is_rejected_without_leaking_the_value() {
        let dir = scratch_dir("bad-line");
        let path = write_env(&dir, "OK=1\nBROKEN line with SUPERSECRETVALUE\n");
        let loaded = load(&path);
        assert!(loaded.is_err());
        let Err(error) = loaded else { return };
        assert!(matches!(error, SecretsError::BadLine { line: 2, .. }));
        assert!(!error.to_string().contains("SUPERSECRETVALUE"));
    }

    #[test]
    fn empty_key_is_rejected() {
        let dir = scratch_dir("empty-key");
        let path = write_env(&dir, "=orphan\n");
        let loaded = load(&path);
        assert!(loaded.is_err());
        let Err(error) = loaded else { return };
        assert!(matches!(error, SecretsError::BadLine { line: 1, .. }));
    }

    #[test]
    fn later_duplicate_wins() {
        let dir = scratch_dir("duplicate");
        let path = write_env(&dir, "TOKEN=first\nTOKEN=second\n");
        let loaded = load(&path);
        assert!(loaded.is_ok(), "{loaded:?}");
        let Ok(secrets) = loaded else { return };
        assert_eq!(secrets.get("TOKEN").map(String::as_str), Some("second"));
    }
}
