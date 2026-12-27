use std::path::Path;
use std::path::PathBuf;

use aankh_protocol::PUBLIC_KEY_BYTES;
use aankh_protocol::derive_node_id;
use ed25519_dalek::Signature;
use ed25519_dalek::Signer;
use ed25519_dalek::SigningKey;
use rand_core::OsRng;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum IdentityError {
    #[error("read node key {path}: {source}")]
    Read { path: PathBuf, source: std::io::Error },
    #[error("write node key {path}: {source}")]
    Write { path: PathBuf, source: std::io::Error },
    #[error("node key {path}: expected {expected} bytes, found {found}")]
    Length { path: PathBuf, expected: usize, found: usize },
}

pub type Result<T, E = IdentityError> = std::result::Result<T, E>;

#[derive(Clone)]
pub struct NodeKey(SigningKey);

impl std::fmt::Debug for NodeKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("NodeKey").field(&self.public_hex()).finish()
    }
}

impl NodeKey {
    pub fn generate() -> Self {
        Self(SigningKey::generate(&mut OsRng))
    }

    pub fn public_bytes(&self) -> [u8; PUBLIC_KEY_BYTES] {
        self.0.verifying_key().to_bytes()
    }

    pub fn public_hex(&self) -> String {
        hex(&self.public_bytes())
    }

    pub fn node_id(&self) -> String {
        derive_node_id(&self.public_bytes())
    }

    pub fn sign(&self, message: &[u8]) -> Signature {
        self.0.sign(message)
    }

    pub(crate) fn seed(&self) -> [u8; PUBLIC_KEY_BYTES] {
        self.0.to_bytes()
    }

    pub fn save(&self, path: &Path) -> Result<()> {
        use std::io::Write;
        let mut file = create_private(path).map_err(|source| IdentityError::Write {
            path: path.to_path_buf(),
            source,
        })?;
        file.write_all(&self.0.to_bytes()).map_err(|source| IdentityError::Write {
            path: path.to_path_buf(),
            source,
        })?;
        set_private(path).map_err(|source| IdentityError::Write {
            path: path.to_path_buf(),
            source,
        })?;
        Ok(())
    }

    pub fn load(path: &Path) -> Result<Self> {
        let bytes = std::fs::read(path).map_err(|source| IdentityError::Read {
            path: path.to_path_buf(),
            source,
        })?;
        let seed: [u8; PUBLIC_KEY_BYTES] = bytes.try_into().map_err(|rejected: Vec<u8>| IdentityError::Length {
            path: path.to_path_buf(),
            expected: PUBLIC_KEY_BYTES,
            found: rejected.len(),
        })?;
        Ok(Self(SigningKey::from_bytes(&seed)))
    }
}

pub fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

#[cfg(unix)]
fn create_private(path: &Path) -> std::io::Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    std::fs::OpenOptions::new().create_new(true).write(true).mode(0o600).open(path)
}

#[cfg(not(unix))]
fn create_private(path: &Path) -> std::io::Result<std::fs::File> {
    std::fs::File::create_new(path)
}

fn set_private(path: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("aankh-core-identity-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let created = std::fs::create_dir_all(&dir);
        assert!(created.is_ok(), "create {}: {created:?}", dir.display());
        dir
    }

    fn mode_of(path: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        let metadata = std::fs::metadata(path);
        assert!(metadata.is_ok(), "stat {}: {metadata:?}", path.display());
        let Ok(metadata) = metadata else { return 0 };
        metadata.permissions().mode() & 0o777
    }

    #[test]
    fn generate_save_load_roundtrip() {
        let dir = scratch_dir("roundtrip");
        let path = dir.join("node-key");
        let key = NodeKey::generate();
        let saved = key.save(&path);
        assert!(saved.is_ok(), "{saved:?}");
        let loaded = NodeKey::load(&path);
        assert!(loaded.is_ok(), "{loaded:?}");
        let Ok(loaded) = loaded else { return };
        assert_eq!(loaded.public_bytes(), key.public_bytes());
        assert_eq!(loaded.public_hex(), key.public_hex());
    }

    #[test]
    fn save_sets_mode_0600() {
        let dir = scratch_dir("mode");
        let path = dir.join("node-key");
        let key = NodeKey::generate();
        let saved = key.save(&path);
        assert!(saved.is_ok(), "{saved:?}");
        assert_eq!(mode_of(&path), 0o600);
    }

    #[test]
    fn save_refuses_to_overwrite() {
        let dir = scratch_dir("overwrite");
        let path = dir.join("node-key");
        let key = NodeKey::generate();
        let saved = key.save(&path);
        assert!(saved.is_ok(), "{saved:?}");
        let second = key.save(&path);
        assert!(second.is_err());
    }

    #[test]
    fn load_missing_fails() {
        let dir = scratch_dir("missing");
        let loaded = NodeKey::load(&dir.join("absent"));
        assert!(loaded.is_err());
        let Err(error) = loaded else { return };
        assert!(matches!(error, IdentityError::Read { .. }));
    }

    #[test]
    fn load_wrong_length_fails() {
        let dir = scratch_dir("wrong-length");
        let path = dir.join("node-key");
        let written = std::fs::write(&path, [0u8; 10]);
        assert!(written.is_ok(), "{written:?}");
        let loaded = NodeKey::load(&path);
        assert!(loaded.is_err());
        let Err(error) = loaded else { return };
        assert!(matches!(error, IdentityError::Length { found: 10, .. }));
    }

    #[test]
    fn public_hex_is_lowercase_and_fixed_width() {
        let key = NodeKey::generate();
        let hexed = key.public_hex();
        assert_eq!(hexed.len(), aankh_protocol::PUBLIC_KEY_BYTES * 2);
        assert_eq!(hexed, hexed.to_lowercase());
    }

    #[test]
    fn node_id_is_stable_and_key_bound() {
        let key = NodeKey::generate();
        let id = key.node_id();
        assert_eq!(id, key.node_id());
        assert_eq!(id.len(), aankh_protocol::NODE_ID_BYTES * 2);
        assert!(id.chars().all(|character| character.is_ascii_hexdigit()));
        let other = NodeKey::generate();
        assert_ne!(id, other.node_id());
        assert_eq!(id, aankh_protocol::derive_node_id(&key.public_bytes()));
    }

    #[test]
    fn sign_verifies_against_public_key() {
        use ed25519_dalek::VerifyingKey;
        let key = NodeKey::generate();
        let message = b"aankh challenge nonce";
        let signature = key.sign(message);
        let verifying = VerifyingKey::from_bytes(&key.public_bytes());
        assert!(verifying.is_ok(), "{verifying:?}");
        let Ok(verifying) = verifying else { return };
        assert!(verifying.verify_strict(message, &signature).is_ok());
        let tampered = b"aankh challenge NONCE";
        assert!(verifying.verify_strict(tampered, &signature).is_err());
    }
}
