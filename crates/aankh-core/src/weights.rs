use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use sha2::Digest;
use tracing::debug;
use tracing::info;

use crate::identity::NodeKey;
use crate::outbox::DEST_STORAGE;
use crate::outbox::KIND_WEIGHTS;
use crate::outbox::Outbox;
use crate::wire::storage;

use aankh_protocol::Message;
use aankh_protocol::SourceSpec;
use aankh_protocol::WeightPut;

pub const WEIGHT_GET_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

const UPLOAD_CHUNK_QUOTA_DIVISOR: u64 = 8;

pub fn safe_key(name: &str) -> String {
    format!("k{}", aankh_protocol::hex::encode(name.as_bytes()))
}

pub fn free_space_bytes(path: &Path) -> Result<u64> {
    let stats = nix::sys::statvfs::statvfs(path).map_err(|error| anyhow::anyhow!("statvfs {}: {error}", path.display()))?;
    Ok(widen(stats.blocks_available()).saturating_mul(widen(stats.fragment_size())))
}

fn widen<T: Into<u64>>(value: T) -> u64 {
    value.into()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CacheEntry {
    pub model: String,
    pub size_bytes: u64,
    pub modified_ms: u64,
}

#[derive(Debug)]
pub struct WeightCache {
    dir: PathBuf,
    floor_bytes: u64,
    pins: Mutex<BTreeMap<String, usize>>,
}

impl WeightCache {
    pub fn open(dir: &Path, free_floor_bytes: u64) -> Result<Self> {
        std::fs::create_dir_all(dir).with_context(|| format!("create weight cache dir {}", dir.display()))?;
        Ok(Self {
            dir: dir.to_path_buf(),
            floor_bytes: free_floor_bytes,
            pins: Mutex::new(BTreeMap::new()),
        })
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn path_for(&self, model: &str) -> PathBuf {
        self.dir.join(safe_key(model))
    }

    pub fn put(&self, model: &str, data: &[u8]) -> Result<()> {
        let path = self.path_for(model);
        let staging = self.dir.join(format!("{}.staging", path.file_name().unwrap_or_default().to_string_lossy()));
        std::fs::write(&staging, data).with_context(|| format!("write weight {}", staging.display()))?;
        std::fs::rename(&staging, &path).with_context(|| format!("stage weight {}", path.display()))?;
        Ok(())
    }

    pub fn get(&self, model: &str) -> Result<Option<Vec<u8>>> {
        let path = self.path_for(model);
        if !path.exists() {
            return Ok(None);
        }
        let data = std::fs::read(&path).with_context(|| format!("read weight {}", path.display()))?;
        touch(&path)?;
        Ok(Some(data))
    }

    pub fn pin(&self, model: &str) {
        let mut pins = lock(&self.pins);
        *pins.entry(model.to_owned()).or_insert(0) += 1;
    }

    pub fn unpin(&self, model: &str) {
        let mut pins = lock(&self.pins);
        if let Some(count) = pins.get_mut(model) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                pins.remove(model);
            }
        }
    }

    pub fn pinned(&self) -> Vec<String> {
        lock(&self.pins).keys().cloned().collect()
    }

    pub fn entries(&self) -> Result<Vec<CacheEntry>> {
        let mut entries = Vec::new();
        let read = std::fs::read_dir(&self.dir).with_context(|| format!("read weight cache dir {}", self.dir.display()))?;
        for entry in read {
            let entry = entry.context("read weight cache entry")?;
            let path = entry.path();
            let name = path.file_name().unwrap_or_default().to_string_lossy().to_string();
            if name.ends_with(".staging") {
                continue;
            }
            let meta = entry.metadata().with_context(|| format!("stat weight {}", path.display()))?;
            let modified_ms = meta
                .modified()
                .ok()
                .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
                .map_or(0, |since| u64::try_from(since.as_millis()).unwrap_or(u64::MAX));
            entries.push(CacheEntry {
                model: name,
                size_bytes: meta.len(),
                modified_ms,
            });
        }
        entries.sort_by_key(|entry| (entry.modified_ms, entry.model.clone()));
        Ok(entries)
    }

    pub fn evict(&self) -> Result<Vec<String>> {
        let free = free_space_bytes(&self.dir)?;
        self.evict_with(free)
    }

    pub fn evict_with(&self, free_bytes: u64) -> Result<Vec<String>> {
        let pinned: BTreeSet<String> = self.pinned().into_iter().map(|model| safe_key(&model)).collect();
        let mut evicted = Vec::new();
        let mut free = free_bytes;
        for entry in self.entries()? {
            if free >= self.floor_bytes {
                break;
            }
            if pinned.contains(&entry.model) {
                continue;
            }
            let path = self.dir.join(&entry.model);
            std::fs::remove_file(&path).with_context(|| format!("evict weight {}", path.display()))?;
            free = free.saturating_add(entry.size_bytes);
            evicted.push(entry.model);
        }
        if !evicted.is_empty() {
            info!(
                count = evicted.len(),
                free_bytes = free,
                floor_bytes = self.floor_bytes,
                "weight cache evicted entries above the free-space floor"
            );
        }
        Ok(evicted)
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

pub(crate) fn touch(path: &Path) -> Result<()> {
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(path)
        .with_context(|| format!("open weight for touch {}", path.display()))?;
    let now = SystemTime::now();
    file.set_times(std::fs::FileTimes::new().set_modified(now))
        .with_context(|| format!("touch weight {}", path.display()))?;
    Ok(())
}

pub fn registry_url(spec: &SourceSpec) -> Result<String> {
    ensure!(!spec.registry.trim().is_empty(), "source spec registry is empty");
    ensure!(!spec.repo.trim().is_empty(), "source spec repo is empty");
    let mut url = reqwest::Url::parse(&spec.registry).context("invalid registry URL")?;
    {
        let mut segments = url.path_segments_mut().map_err(|()| anyhow::anyhow!("registry URL cannot contain a path"))?;
        segments.pop_if_empty();
        segments.extend(spec.repo.trim_matches('/').split('/'));
        for part in [spec.tag.as_deref(), spec.quant.as_deref()] {
            if let Some(part) = part.map(str::trim).filter(|part| !part.is_empty()) {
                segments.push(part);
            }
        }
    }
    Ok(url.into())
}

pub async fn pull_registry(spec: &SourceSpec) -> Result<Vec<u8>> {
    let url = registry_url(spec)?;
    let response = reqwest::get(&url)
        .await
        .map_err(reqwest::Error::without_url)
        .context("pull weight from registry")?;
    let status = response.status();
    ensure!(status.is_success(), "registry responded {status}");
    let bytes = response.bytes().await.map_err(reqwest::Error::without_url).context("read weight body")?;
    Ok(bytes.to_vec())
}

fn verify_weight(spec: &SourceSpec, data: &[u8]) -> Result<()> {
    let actual = aankh_protocol::hex::encode(&sha2::Sha256::digest(data));
    ensure!(actual == spec.sha256, "weight does not match the approved content identity");
    Ok(())
}

pub async fn ensure_weight(
    cache: &WeightCache,
    outbox: Option<&Outbox>,
    storage_address: Option<&str>,
    key: &NodeKey,
    spec: Option<&SourceSpec>,
    model: &str,
) -> Result<PathBuf> {
    let spec = spec.with_context(|| format!("weight '{model}' has no approved source"))?;
    let content_id = spec.content_id().context("weight source requires a lowercase SHA-256 digest")?;
    if let Some(data) = cache.get(&content_id).context("read the weight cache")? {
        verify_weight(spec, &data).context("verify cached weight")?;
        debug!(model, size_bytes = data.len(), "weight cache hit");
        return Ok(cache.path_for(&content_id));
    }
    if let Some(address) = storage_address {
        match storage::weight_get(address, key, &content_id, WEIGHT_GET_TIMEOUT).await {
            Ok(Some(data)) => {
                verify_weight(spec, &data).context("verify storage-served weight")?;
                cache.put(&content_id, &data).context("cache the storage-served weight")?;
                info!(model, size_bytes = data.len(), "weight filled from the storage cache");
                let _ = cache.evict();
                return Ok(cache.path_for(&content_id));
            }
            Ok(None) => debug!(model, "storage cache miss"),
            Err(error) => debug!(%error, model, "storage weight fetch failed; falling through to the registry"),
        }
    }
    let data = pull_registry(spec).await?;
    verify_weight(spec, &data).context("verify registry weight")?;
    cache.put(&content_id, &data).context("cache the pulled weight")?;
    info!(model, size_bytes = data.len(), "weight pulled from the native registry");
    if let Some(outbox) = outbox {
        queue_upload(outbox, &content_id, &data)?;
    }
    let _ = cache.evict();
    Ok(cache.path_for(&content_id))
}

pub fn queue_weight_upload(outbox: &Outbox, model: &str, data: &[u8], chunk_bytes: usize) -> Result<()> {
    ensure!(chunk_bytes > 0, "weight chunk size must be positive");
    ensure!(!data.is_empty(), "weight must not be empty");
    let actual = format!("sha256:{}", aankh_protocol::hex::encode(&sha2::Sha256::digest(data)));
    ensure!(model == actual, "weight does not match the approved content identity");
    let size_bytes = u64::try_from(data.len()).context("weight size out of range")?;
    let chunk_count = data.len().div_ceil(chunk_bytes);
    let chunks = u32::try_from(chunk_count).context("weight chunk count out of range")?;
    for (seq, chunk) in data.chunks(chunk_bytes).enumerate() {
        let seq = u32::try_from(seq).context("weight chunk index out of range")?;
        queue_weight_chunk(outbox, model, seq, chunks, size_bytes, aankh_protocol::hex::encode(chunk))?;
    }
    outbox.commit().context("commit the weight upload")?;
    debug!(model, chunks, size_bytes, "weight upload queued for the storage cache");
    Ok(())
}

fn queue_weight_chunk(outbox: &Outbox, model: &str, seq: u32, chunks: u32, size_bytes: u64, bytes: String) -> Result<()> {
    let payload = Message::WeightPut(WeightPut {
        model: model.to_owned(),
        bytes,
        size_bytes,
        seq,
        chunks,
    });
    let text = serde_json::to_string(&payload).context("serialize the weight upload")?;
    outbox.push(DEST_STORAGE, KIND_WEIGHTS, text).context("queue the weight chunk")?;
    Ok(())
}

fn queue_upload(outbox: &Outbox, model: &str, data: &[u8]) -> Result<()> {
    let quota_chunk = outbox.disk_bytes() / UPLOAD_CHUNK_QUOTA_DIVISOR;
    let chunk = quota_chunk.min(storage::WEIGHT_CHUNK_BYTES);
    let chunk_bytes = usize::try_from(chunk).unwrap_or(usize::MAX).max(1);
    queue_weight_upload(outbox, model, data, chunk_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch_dir(name: &str) -> Option<PathBuf> {
        let dir = std::env::temp_dir().join(format!("aankh-weights-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).ok()?;
        Some(dir)
    }

    #[test]
    fn put_then_get_round_trips() {
        let Some(dir) = scratch_dir("round-trip") else { return };
        let Some(cache) = WeightCache::open(&dir, 0).ok() else { return };
        assert!(cache.put("model-a", b"weights").is_ok(), "put");
        let got = cache.get("model-a").ok().flatten();
        assert_eq!(got.as_deref(), Some(&b"weights"[..]));
        assert_eq!(cache.get("model-b").ok().flatten(), None);
    }

    #[test]
    fn eviction_skips_pins_and_honors_the_floor() {
        let Some(dir) = scratch_dir("evict") else { return };
        let Some(cache) = WeightCache::open(&dir, 250).ok() else { return };
        assert!(cache.put("old", &[0u8; 100]).is_ok(), "put");
        std::thread::sleep(std::time::Duration::from_millis(10));
        assert!(cache.put("mid", &[1u8; 100]).is_ok(), "put");
        std::thread::sleep(std::time::Duration::from_millis(10));
        assert!(cache.put("new", &[2u8; 100]).is_ok(), "put");
        cache.pin("old");
        let evicted = cache.evict_with(0).ok();
        assert_eq!(evicted.as_deref(), Some(&[safe_key("mid"), safe_key("new")][..]));
        assert!(cache.get("old").ok().flatten().is_some(), "pinned weight survives");
        assert!(cache.get("mid").ok().flatten().is_none(), "unpinned weight evicted");
        assert_eq!(cache.pinned(), vec!["old".to_owned()]);
    }

    #[test]
    fn eviction_stops_at_the_floor() {
        let Some(dir) = scratch_dir("floor") else { return };
        let Some(cache) = WeightCache::open(&dir, 150).ok() else { return };
        assert!(cache.put("a", &[0u8; 100]).is_ok(), "put");
        std::thread::sleep(std::time::Duration::from_millis(10));
        assert!(cache.put("b", &[1u8; 100]).is_ok(), "put");
        let evicted = cache.evict_with(100).ok();
        assert_eq!(evicted.as_deref(), Some(&[safe_key("a")][..]));
        assert!(cache.get("b").ok().flatten().is_some(), "newest weight survives");
    }

    #[test]
    fn pins_are_reference_counted() {
        let Some(dir) = scratch_dir("pins") else { return };
        let Some(cache) = WeightCache::open(&dir, 0).ok() else { return };
        cache.pin("shared");
        cache.pin("shared");
        cache.unpin("shared");
        assert_eq!(cache.pinned(), vec!["shared".to_owned()]);
        cache.unpin("shared");
        assert!(cache.pinned().is_empty(), "pin released the model");
        cache.unpin("shared");
        assert!(cache.pinned().is_empty(), "repeated unpin stays quiet");
    }

    #[test]
    fn safe_keys_stay_injective() {
        let encoded = safe_key("org/model v1");
        assert_ne!(encoded, safe_key("org/model v2"));
        assert_ne!(encoded, safe_key(&encoded));
        assert!(!encoded.contains('/'));
        assert!(!encoded.contains(' '));
        assert!(!safe_key("m.staging").ends_with(".staging"));
        for reserved in ["", ".", ".."] {
            assert!(!matches!(safe_key(reserved).as_str(), "" | "." | ".."), "{reserved:?}");
        }
    }

    #[tokio::test]
    async fn cached_weight_must_match_approved_content() {
        let Some(dir) = scratch_dir("approved-content") else { return };
        let Some(cache) = WeightCache::open(&dir, 0).ok() else { return };
        let source = SourceSpec {
            registry: "http://127.0.0.1:1".to_owned(),
            repo: "model".to_owned(),
            sha256: aankh_protocol::hex::encode(&sha2::Sha256::digest(b"approved")),
            tag: None,
            quant: None,
        };
        let Some(content_id) = source.content_id() else { return };
        assert!(cache.put(&content_id, b"tampered").is_ok());
        let key = NodeKey::generate();
        let rejected = ensure_weight(&cache, None, None, &key, Some(&source), "model").await;
        assert!(rejected.is_err());
        assert!(cache.put(&content_id, b"approved").is_ok());
        let accepted = ensure_weight(&cache, None, None, &key, Some(&source), "model").await;
        assert_eq!(accepted.ok(), Some(cache.path_for(&content_id)));
        assert!(ensure_weight(&cache, None, None, &key, None, "model").await.is_err());
    }

    #[tokio::test]
    async fn registry_errors_do_not_expose_credentials() {
        let source = SourceSpec {
            registry: "http://reader:password@127.0.0.1:0?token=secret".to_owned(),
            repo: "model".to_owned(),
            sha256: "a".repeat(64),
            tag: None,
            quant: None,
        };
        let error = pull_registry(&source).await.err().map(|error| format!("{error:#}"));
        assert!(error.is_some());
        let text = error.unwrap_or_default();
        assert!(!text.contains("password"));
        assert!(!text.contains("secret"));
    }

    #[test]
    fn registry_urls_join_the_source_parts() {
        let spec = SourceSpec {
            registry: "http://reg.internal:8080/".to_owned(),
            repo: "org/model".to_owned(),
            sha256: "a".repeat(64),
            tag: Some("v1".to_owned()),
            quant: Some("q4".to_owned()),
        };
        let url = registry_url(&spec).ok();
        assert_eq!(url.as_deref(), Some("http://reg.internal:8080/org/model/v1/q4"));
        let bare = SourceSpec {
            registry: "http://reg".to_owned(),
            repo: "model".to_owned(),
            sha256: "a".repeat(64),
            tag: None,
            quant: None,
        };
        assert_eq!(registry_url(&bare).ok().as_deref(), Some("http://reg/model"));
        let empty = SourceSpec {
            registry: "  ".to_owned(),
            repo: "model".to_owned(),
            sha256: "a".repeat(64),
            tag: None,
            quant: None,
        };
        assert!(registry_url(&empty).is_err());
    }
}
