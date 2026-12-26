use std::path::Path;
use std::path::PathBuf;

use anyhow::Context;
use anyhow::Result;

use aankh_core::identity::NodeKey;

pub fn key_path() -> Result<PathBuf> {
    let home = std::env::home_dir().context("resolve the home directory for the cockpit key")?;
    Ok(home.join(".aankh").join("cockpit-key"))
}

pub fn load_or_generate(path: &Path) -> Result<NodeKey> {
    if path.exists() {
        return NodeKey::load(path).with_context(|| format!("load cockpit key {}", path.display()));
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).with_context(|| format!("create key directory {}", parent.display()))?;
    }
    let key = NodeKey::generate();
    key.save(path).with_context(|| format!("save cockpit key {}", path.display()))?;
    Ok(key)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_key_persists_and_reloads() {
        let root = std::env::temp_dir().join(format!("aankh-cockpit-key-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let path = root.join("nested").join("cockpit-key");
        let first = load_or_generate(&path);
        assert!(first.is_ok(), "{:?}", first.err());
        let second = load_or_generate(&path);
        assert!(second.is_ok(), "{:?}", second.err());
        assert_eq!(first.ok().map(|key| key.node_id()), second.ok().map(|key| key.node_id()));
        let _ = std::fs::remove_dir_all(&root);
    }
}
