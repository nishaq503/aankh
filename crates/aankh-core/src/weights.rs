use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use sha2::Digest;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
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
static STAGING_ID: AtomicU64 = AtomicU64::new(0);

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

pub(crate) fn reserve_write_budget(path: &Path, floor: u64, budget: &mut u64, length: usize) -> Result<()> {
    let length = u64::try_from(length).context("weight chunk size out of range")?;
    if *budget < length {
        let free = free_space_bytes(path.parent().context("weight path has no parent")?)?;
        let available = free.saturating_sub(floor);
        ensure!(available >= length, "weight transfer is backpressured by the free-space floor");
        *budget = available.min((8 * 1024 * 1024).max(length));
    }
    *budget -= length;
    Ok(())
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

    pub fn free_floor_bytes(&self) -> u64 {
        self.floor_bytes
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
            if !meta.is_file() {
                continue;
            }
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
        self.evict_with_hook(free_bytes, || {})
    }

    fn evict_with_hook(&self, free_bytes: u64, after_pin_snapshot: impl FnOnce()) -> Result<Vec<String>> {
        let entries = self.entries()?;
        let pins = lock(&self.pins);
        let pinned: BTreeSet<String> = pins.keys().map(|model| safe_key(model)).collect();
        after_pin_snapshot();
        let mut evicted = Vec::new();
        let mut free = free_bytes;
        for entry in entries {
            if free >= self.floor_bytes {
                break;
            }
            if pinned.contains(&entry.model) || self.dir.join(".uploads").join(&entry.model).exists() {
                continue;
            }
            let path = self.dir.join(&entry.model);
            std::fs::remove_file(&path).with_context(|| format!("evict weight {}", path.display()))?;
            free = free.saturating_add(entry.size_bytes);
            evicted.push(entry.model);
        }
        drop(pins);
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

async fn registry_artifact_url(spec: &SourceSpec) -> Result<String> {
    let mut base = reqwest::Url::parse(&spec.registry).context("invalid registry URL")?;
    let host = base.host_str().unwrap_or_default().to_ascii_lowercase();
    let repo = spec.repo.trim_matches('/');
    ensure!(
        !repo.is_empty() && repo.split('/').all(|part| !part.is_empty() && part != "." && part != ".."),
        "invalid source repository"
    );
    if host == "huggingface.co" || host.ends_with(".huggingface.co") {
        let revision = spec.tag.as_deref().unwrap_or("main");
        {
            let mut segments = base.path_segments_mut().map_err(|()| anyhow::anyhow!("invalid registry URL"))?;
            segments.pop_if_empty().extend(["api", "models"]);
            segments.extend(repo.split('/'));
            segments.extend(["revision", revision]);
        }
        base.query_pairs_mut().append_pair("blobs", "true");
        let value = registry_metadata(base.as_str()).await?;
        let file = huggingface_artifact(&value, spec)?;
        let mut url = reqwest::Url::parse(&spec.registry).context("invalid registry URL")?;
        {
            let mut segments = url.path_segments_mut().map_err(|()| anyhow::anyhow!("invalid registry URL"))?;
            segments.pop_if_empty().extend(repo.split('/'));
            segments.extend(["resolve", revision]);
            segments.extend(file.split('/'));
        }
        return Ok(url.into());
    }
    if host == "registry.ollama.ai" || host == "ollama.com" || host == "www.ollama.com" {
        if host != "registry.ollama.ai" {
            base.set_host(Some("registry.ollama.ai")).context("invalid Ollama registry")?;
        }
        let repo = if repo.contains('/') { repo.to_owned() } else { format!("library/{repo}") };
        let tag = spec.tag.as_deref().or(spec.quant.as_deref()).unwrap_or("latest");
        {
            let mut segments = base.path_segments_mut().map_err(|()| anyhow::anyhow!("invalid registry URL"))?;
            segments.pop_if_empty().push("v2").extend(repo.split('/')).extend(["manifests", tag]);
        }
        let manifest = registry_metadata(base.as_str()).await?;
        let digest = format!("sha256:{}", spec.sha256);
        ensure!(ollama_has_model_layer(&manifest, &digest), "approved model layer is not in the Ollama manifest");
        let mut url = reqwest::Url::parse(&spec.registry).context("invalid registry URL")?;
        if host != "registry.ollama.ai" {
            url.set_host(Some("registry.ollama.ai")).context("invalid Ollama registry")?;
        }
        {
            let mut segments = url.path_segments_mut().map_err(|()| anyhow::anyhow!("invalid registry URL"))?;
            segments.pop_if_empty().push("v2").extend(repo.split('/')).extend(["blobs", digest.as_str()]);
        }
        return Ok(url.into());
    }
    registry_url(spec)
}

fn huggingface_artifact<'a>(value: &'a serde_json::Value, spec: &SourceSpec) -> Result<&'a str> {
    let siblings = value
        .get("siblings")
        .and_then(serde_json::Value::as_array)
        .context("Hugging Face response has no files")?;
    let quant = spec.quant.as_deref().map(str::to_ascii_lowercase);
    let mut matching = siblings.iter().filter_map(|entry| {
        let name = entry.get("rfilename")?.as_str()?;
        let lfs = entry.get("lfs")?;
        let oid = lfs.get("sha256").or_else(|| lfs.get("oid"))?.as_str()?;
        let digest = oid.strip_prefix("sha256:").unwrap_or(oid);
        let quant_matches = quant.as_deref().is_none_or(|quant| name.to_ascii_lowercase().contains(quant));
        (digest == spec.sha256 && quant_matches).then_some(name)
    });
    let file = matching.next().context("approved Hugging Face artifact is missing")?;
    ensure!(matching.next().is_none(), "approved Hugging Face artifact is ambiguous");
    Ok(file)
}

fn ollama_has_model_layer(manifest: &serde_json::Value, digest: &str) -> bool {
    manifest.get("layers").and_then(serde_json::Value::as_array).is_some_and(|layers| {
        layers.iter().any(|layer| {
            layer.get("digest").and_then(serde_json::Value::as_str) == Some(digest)
                && layer.get("mediaType").and_then(serde_json::Value::as_str) == Some("application/vnd.ollama.image.model")
        })
    })
}

async fn registry_metadata(url: &str) -> Result<serde_json::Value> {
    const MAX_METADATA: usize = 4 * 1024 * 1024;
    let mut response = reqwest::get(url)
        .await
        .map_err(reqwest::Error::without_url)
        .context("fetch registry metadata")?;
    ensure!(response.status().is_success(), "registry metadata responded {}", response.status());
    let mut data = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(reqwest::Error::without_url).context("read registry metadata")? {
        ensure!(chunk.len() <= MAX_METADATA.saturating_sub(data.len()), "registry metadata too large");
        data.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&data).context("parse registry metadata")
}

async fn pull_registry_to_file(spec: &SourceSpec, path: &Path, floor: u64) -> Result<()> {
    let url = registry_artifact_url(spec).await?;
    let mut response = reqwest::get(&url)
        .await
        .map_err(reqwest::Error::without_url)
        .context("pull weight from registry")?;
    ensure!(response.status().is_success(), "registry responded {}", response.status());
    let mut file = tokio::fs::File::create(path).await.context("create staged weight")?;
    let mut budget = 0;
    while let Some(chunk) = response.chunk().await.map_err(reqwest::Error::without_url).context("read weight body")? {
        reserve_write_budget(path, floor, &mut budget, chunk.len())?;
        file.write_all(&chunk).await.context("write staged weight")?;
    }
    file.flush().await.context("flush staged weight")?;
    Ok(())
}

async fn verify_weight(spec: &SourceSpec, path: &Path) -> Result<u64> {
    let mut file = tokio::fs::File::open(path).await.context("open weight for verification")?;
    let mut digest = sha2::Sha256::new();
    let mut size = 0u64;
    let mut buffer = vec![0u8; 128 * 1024];
    loop {
        let read = file.read(&mut buffer).await.context("read weight for verification")?;
        if read == 0 {
            break;
        }
        digest.update(&buffer[..read]);
        size += u64::try_from(read).context("weight size out of range")?;
    }
    ensure!(
        size > 0 && aankh_protocol::hex::encode(&digest.finalize()) == spec.sha256,
        "weight does not match the approved content identity"
    );
    Ok(size)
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
    let path = cache.path_for(&content_id);
    if tokio::fs::try_exists(&path).await.context("inspect the weight cache")? {
        match verify_weight(spec, &path).await {
            Ok(size_bytes) => {
                touch(&path)?;
                debug!(model, size_bytes, "weight cache hit");
                return Ok(path);
            }
            Err(error) => debug!(%error, model, "cached weight failed verification; fetching a replacement"),
        }
    }
    let _ = cache.evict()?;
    let staging = cache.dir().join(format!(
        "{}-{}-{}.staging",
        safe_key(&content_id),
        std::process::id(),
        STAGING_ID.fetch_add(1, Ordering::Relaxed)
    ));
    let result = async {
        if let Some(address) = storage_address {
            match storage::weight_get_to_file(address, key, &content_id, WEIGHT_GET_TIMEOUT, &staging, cache.free_floor_bytes()).await {
                Ok(true) => {
                    let size_bytes = verify_weight(spec, &staging).await.context("verify storage-served weight")?;
                    tokio::fs::rename(&staging, &path).await.context("publish storage-served weight")?;
                    info!(model, size_bytes, "weight filled from the storage cache");
                    return Ok(path.clone());
                }
                Ok(false) => debug!(model, "storage cache miss"),
                Err(error) => debug!(%error, model, "storage weight fetch failed; falling through to the registry"),
            }
        }
        pull_registry_to_file(spec, &staging, cache.free_floor_bytes()).await?;
        let size_bytes = verify_weight(spec, &staging).await.context("verify registry weight")?;
        if outbox.is_some() {
            storage::queue_weight_upload_file(cache, &content_id, &staging)?;
        }
        tokio::fs::rename(&staging, &path).await.context("publish registry weight")?;
        info!(model, size_bytes, "weight pulled from the native registry");
        Ok(path.clone())
    }
    .await;
    let _ = tokio::fs::remove_file(&staging).await;
    result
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
    fn eviction_serializes_new_pins_with_its_snapshot() -> Result<()> {
        let dir = scratch_dir("pin-eviction-race").context("create test cache directory")?;
        let cache = WeightCache::open(&dir, 1)?;
        cache.put("model", b"weight")?;
        let mut blocked = false;
        let evicted = cache.evict_with_hook(0, || {
            blocked = matches!(cache.pins.try_lock(), Err(std::sync::TryLockError::WouldBlock));
        })?;
        ensure!(blocked, "a pin could be registered against a stale eviction snapshot");
        ensure!(evicted == [safe_key("model")]);
        cache.pin("model");
        ensure!(cache.pinned() == ["model"]);
        Ok(())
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
        let Some(dir) = scratch_dir("registry-errors") else { return };
        let error = pull_registry_to_file(&source, &dir.join("download.staging"), 0)
            .await
            .err()
            .map(|error| format!("{error:#}"));
        assert!(error.is_some());
        let text = error.unwrap_or_default();
        assert!(!text.contains("password"));
        assert!(!text.contains("secret"));
    }

    #[test]
    fn native_registry_selection_requires_approved_identity_and_quant() {
        let digest = "a".repeat(64);
        let spec = SourceSpec {
            registry: "https://huggingface.co".to_owned(),
            repo: "owner/repo".to_owned(),
            sha256: digest.clone(),
            tag: None,
            quant: Some("q4_k_m".to_owned()),
        };
        let metadata = serde_json::json!({"siblings": [
            {"rfilename": "model-Q4_K_M.gguf", "lfs": {"sha256": digest}},
            {"rfilename": "model-Q8.gguf", "lfs": {"sha256": "b".repeat(64)}}
        ]});
        assert_eq!(huggingface_artifact(&metadata, &spec).ok(), Some("model-Q4_K_M.gguf"));
        let wrong_quant = SourceSpec {
            quant: Some("q8".to_owned()),
            ..spec.clone()
        };
        assert!(huggingface_artifact(&metadata, &wrong_quant).is_err());
        let duplicate = serde_json::json!({"siblings": [
            {"rfilename": "first-q4_k_m.gguf", "lfs": {"oid": format!("sha256:{}", spec.sha256)}},
            {"rfilename": "second-q4_k_m.gguf", "lfs": {"sha256": spec.sha256}}
        ]});
        assert!(huggingface_artifact(&duplicate, &spec).is_err());
        let wanted = format!("sha256:{}", spec.sha256);
        let manifest = serde_json::json!({"layers": [
            {"digest": wanted, "mediaType": "application/vnd.ollama.image.model"},
            {"digest": "sha256:other", "mediaType": "application/vnd.ollama.image.params"}
        ]});
        assert!(ollama_has_model_layer(&manifest, &wanted));
        assert!(!ollama_has_model_layer(&manifest, "sha256:other"));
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
