use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;
use std::time::Instant;

use aankh_protocol::telemetry::Readiness;
use adapter::client::AdapterClient;
use adapter::contract::EngineSpec;
use adapter::contract::Handshake;
use adapter::contract::TOKEN_ENV;
use anyhow::Context;
use anyhow::Result;
use rand_core::OsRng;
use rand_core::RngCore;
use tokio::io::AsyncBufReadExt;
use tokio::io::AsyncWriteExt;
use tokio::process::Child;
use tokio::process::Command;

use crate::config::Config;
use crate::config::EngineConfig;
use crate::outbox::DEST_HUB;
use crate::outbox::KIND_TELEMETRY;
use crate::outbox::Outbox;
use crate::probes::Probes;
use crate::telemetry::Store;
use aankh_protocol::telemetry::SamplePayload;

const EXIT_CLEAN: i32 = 0;
const EXIT_PERMANENT: i32 = 3;

const MAX_ADAPTER_RESTARTS: usize = 3;
const STABLE_UPTIME: Duration = Duration::from_secs(60);

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);

const ADAPTER_SHUTDOWN_WINDOW: Duration = Duration::from_secs(20);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestartDecision {
    Reboot,
    PermanentDown,
    CleanExit,
}

fn restart_decision(code: Option<i32>, credit: usize) -> RestartDecision {
    if code == Some(EXIT_PERMANENT) {
        return RestartDecision::PermanentDown;
    }
    if code == Some(EXIT_CLEAN) && credit == 0 {
        return RestartDecision::CleanExit;
    }
    if credit == 0 {
        return RestartDecision::PermanentDown;
    }
    RestartDecision::Reboot
}

fn engine_api_key(secrets: &BTreeMap<String, String>, engine_name: &str) -> Option<String> {
    let mut key = String::from("AANKH_ENGINE_API_KEY_");
    for ch in engine_name.chars() {
        if ch.is_ascii_alphanumeric() {
            key.push(ch.to_ascii_uppercase());
        } else {
            key.push('_');
        }
    }
    secrets.get(&key).filter(|value| !value.is_empty()).cloned()
}

fn resolve_adapter_bin(explicit: Option<&Path>) -> PathBuf {
    if let Some(path) = explicit {
        return path.to_path_buf();
    }
    match std::env::current_exe() {
        Ok(exe) => exe.parent().map_or_else(|| PathBuf::from("aankh-adapter"), |dir| dir.join("aankh-adapter")),
        Err(_) => PathBuf::from("aankh-adapter"),
    }
}

fn random_token() -> String {
    use std::fmt::Write;
    let mut bytes = [0u8; 32];
    OsRng.fill_bytes(&mut bytes);
    let mut token = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(token, "{byte:02x}");
    }
    token
}

#[derive(Debug, Clone)]
pub struct EngineView {
    pub name: String,
    pub port: Option<u16>,
    pub token: Option<String>,
    pub ready: bool,
}

struct EngineSlot {
    config: EngineConfig,
    spec: EngineSpec,
    child: Option<Child>,
    client: Option<AdapterClient>,
    started_at: Option<Instant>,
    restarts_left: usize,
    down_alerted: bool,
    down: bool,
    engine_pid: Option<u32>,
    port: Option<u16>,
    token: Option<String>,
    ready: bool,
}

pub struct Supervisor {
    slots: Vec<EngineSlot>,
    adapter_bin: PathBuf,
    probes: Probes,
    stopped: bool,
}

impl Supervisor {
    pub fn new(config: &Config, secrets: &BTreeMap<String, String>, adapter_bin: Option<&Path>) -> Self {
        let slots = config
            .engines
            .iter()
            .map(|engine| {
                let spec = engine.to_spec(engine_api_key(secrets, &engine.name));
                EngineSlot {
                    config: engine.clone(),
                    spec,
                    child: None,
                    client: None,
                    started_at: None,
                    restarts_left: MAX_ADAPTER_RESTARTS,
                    down_alerted: false,
                    down: false,
                    engine_pid: None,
                    port: None,
                    token: None,
                    ready: false,
                }
            })
            .collect();
        Self {
            slots,
            adapter_bin: resolve_adapter_bin(adapter_bin),
            probes: Probes::new(),
            stopped: false,
        }
    }

    pub fn engine_views(&self) -> Vec<EngineView> {
        self.slots
            .iter()
            .map(|slot| EngineView {
                name: slot.config.name.clone(),
                port: slot.port,
                token: slot.token.clone(),
                ready: slot.ready,
            })
            .collect()
    }

    pub async fn tick(&mut self, store: &Store, outbox: Option<&Outbox>) {
        if self.stopped {
            return;
        }
        let mut records = Vec::new();
        for slot in &mut self.slots {
            poll_slot(&self.adapter_bin, slot, &mut records).await;
        }
        let snapshot = self.probes.snapshot().await;
        if let Err(error) = store.record_sample(&snapshot, &records) {
            tracing::error!(%error, "telemetry sample not stored");
        }
        if let Some(outbox) = outbox {
            let payload = SamplePayload {
                taken_at_ms: snapshot.taken_at_ms,
                os: snapshot,
                engines: records,
            };
            match serde_json::to_string(&payload) {
                Ok(text) => {
                    if let Err(error) = outbox.push(DEST_HUB, KIND_TELEMETRY, text) {
                        tracing::error!(%error, "telemetry sample not queued");
                    }
                }
                Err(error) => tracing::error!(%error, "telemetry sample not serializable"),
            }
        }
    }

    pub async fn shutdown(&mut self) {
        self.stopped = true;
        for slot in &mut self.slots {
            let Some(mut child) = slot.child.take() else {
                slot.client = None;
                slot.engine_pid = None;
                slot.port = None;
                slot.token = None;
                slot.ready = false;
                continue;
            };
            if let Some(pid) = child.id()
                && let Ok(pid) = i32::try_from(pid)
            {
                let signal = nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), nix::sys::signal::Signal::SIGTERM);
                if let Err(error) = signal {
                    tracing::warn!(engine = %slot.config.name, %error, "SIGTERM to adapter failed; forcing");
                }
            }
            let deadline = tokio::time::Instant::now() + ADAPTER_SHUTDOWN_WINDOW;
            loop {
                match child.try_wait() {
                    Ok(Some(_)) | Err(_) => break,
                    Ok(None) if tokio::time::Instant::now() >= deadline => {
                        let _ = child.start_kill();
                        break;
                    }
                    Ok(None) => tokio::time::sleep(Duration::from_millis(100)).await,
                }
            }
            slot.client = None;
            slot.started_at = None;
            slot.engine_pid = None;
            slot.port = None;
            slot.token = None;
            slot.ready = false;
        }
    }
}

impl Drop for Supervisor {
    fn drop(&mut self) {
        for slot in &self.slots {
            if let Some(child) = &slot.child
                && let Some(pid) = child.id()
                && let Ok(pid) = i32::try_from(pid)
            {
                let _ = nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), nix::sys::signal::Signal::SIGKILL);
            }
            if let Some(pid) = slot.engine_pid
                && let Ok(pid) = i32::try_from(pid)
            {
                let _ = nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), nix::sys::signal::Signal::SIGKILL);
            }
        }
    }
}

async fn poll_slot(adapter_bin: &Path, slot: &mut EngineSlot, records: &mut Vec<aankh_protocol::telemetry::EngineRecord>) {
    if slot.down {
        return;
    }
    if slot.started_at.is_some_and(|started| started.elapsed() >= STABLE_UPTIME) {
        slot.restarts_left = MAX_ADAPTER_RESTARTS;
        slot.started_at = None;
    }
    if let Some(child) = slot.child.as_mut() {
        match child.try_wait() {
            Ok(Some(status)) => {
                let code = status.code();
                slot.child = None;
                slot.client = None;
                slot.started_at = None;
                slot.port = None;
                slot.token = None;
                slot.ready = false;
                match restart_decision(code, slot.restarts_left) {
                    RestartDecision::Reboot => {
                        slot.restarts_left -= 1;
                        tracing::warn!(engine = %slot.config.name, code, "adapter exited; restarting (credit {} left)", slot.restarts_left);
                        if let Err(error) = start_adapter(adapter_bin, slot).await {
                            if slot.restarts_left == 0 {
                                mark_down(slot, &format!("adapter restart failed with no credit left; engine marked down: {error}"));
                            } else {
                                tracing::error!(engine = %slot.config.name, %error, "adapter restart failed");
                            }
                        }
                    }
                    RestartDecision::CleanExit => {
                        slot.down = true;
                        tracing::info!(engine = %slot.config.name, "adapter exited cleanly; not restarted");
                    }
                    RestartDecision::PermanentDown => {
                        mark_down(slot, "adapter exited permanently; engine marked down and will not be restarted");
                    }
                }
                return;
            }
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(engine = %slot.config.name, %error, "adapter status unknown");
                return;
            }
        }
    } else if let Err(error) = start_adapter(adapter_bin, slot).await {
        slot.restarts_left = slot.restarts_left.saturating_sub(1);
        if slot.restarts_left == 0 {
            mark_down(slot, &format!("adapter could not be started; engine marked down: {error}"));
        } else {
            tracing::warn!(engine = %slot.config.name, %error, "adapter start failed; will retry");
        }
        return;
    }

    let metrics = match slot.client.as_ref() {
        Some(client) => client.metrics().await,
        None => return,
    };
    match metrics {
        Ok(record) => {
            slot.ready = record.health.readiness == Readiness::Ready;
            if record.health.readiness == Readiness::Down {
                alert_down(slot, &format!("engine down: {}", record.health.reason.as_deref().unwrap_or("unknown")));
            } else if slot.down_alerted {
                slot.down_alerted = false;
                tracing::info!(engine = %slot.config.name, "engine recovered");
            }
            records.push(record);
        }
        Err(error) => {
            slot.ready = false;
            tracing::warn!(engine = %slot.config.name, %error, "adapter metrics poll failed");
        }
    }
}

async fn start_adapter(adapter_bin: &Path, slot: &mut EngineSlot) -> Result<()> {
    let token = random_token();
    let mut command = Command::new(adapter_bin);
    command
        .env(TOKEN_ENV, &token)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::inherit())
        .kill_on_drop(true);
    let mut child = command.spawn().with_context(|| format!("spawn adapter for {}", slot.config.name))?;

    let spec_line = serde_json::to_string(&slot.spec).context("serialize engine spec")?;
    let mut stdin = child.stdin.take().context("adapter stdin pipe")?;
    stdin.write_all(spec_line.as_bytes()).await.context("write engine spec")?;
    stdin.write_all(b"\n").await.context("write engine spec newline")?;
    drop(stdin);

    let stdout = child.stdout.take().context("adapter stdout pipe")?;
    let mut reader = tokio::io::BufReader::new(stdout);
    let mut line = String::new();
    let read = tokio::time::timeout(HANDSHAKE_TIMEOUT, reader.read_line(&mut line))
        .await
        .context("handshake timeout")?
        .context("read handshake line")?;
    if read == 0 {
        anyhow::bail!("adapter closed stdout without a handshake");
    }
    let handshake = Handshake::parse(line.trim()).context("parse handshake")?;
    if handshake.engine != slot.config.name {
        anyhow::bail!("handshake engine {:?} does not match configured {:?}", handshake.engine, slot.config.name);
    }

    let client = AdapterClient::new(handshake.port, &token).context("build adapter client")?;
    slot.child = Some(child);
    slot.engine_pid = handshake.engine_pid;
    slot.client = Some(client);
    slot.started_at = Some(Instant::now());
    slot.port = Some(handshake.port);
    slot.token = Some(token.clone());
    slot.ready = false;
    tracing::info!(
        engine = %slot.config.name,
        mode = ?slot.spec.mode,
        adapter_pid = ?slot.child.as_ref().and_then(Child::id),
        "adapter connected"
    );
    Ok(())
}

fn mark_down(slot: &mut EngineSlot, message: &str) {
    slot.down = true;
    slot.restarts_left = 0;
    slot.down_alerted = true;
    tracing::error!(engine = %slot.config.name, mode = ?slot.spec.mode, "{message}");
}

fn alert_down(slot: &mut EngineSlot, message: &str) {
    if !slot.down_alerted {
        slot.down_alerted = true;
        tracing::error!(engine = %slot.config.name, mode = ?slot.spec.mode, "{message}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restart_policy_covers_exit_codes_and_credit() {
        assert_eq!(
            restart_decision(Some(EXIT_PERMANENT), 3),
            RestartDecision::PermanentDown,
            "permanent class never retries"
        );
        assert_eq!(restart_decision(Some(EXIT_PERMANENT), 0), RestartDecision::PermanentDown);
        assert_eq!(restart_decision(Some(1), 2), RestartDecision::Reboot, "transient exit reboots on credit");
        assert_eq!(
            restart_decision(Some(EXIT_CLEAN), 0),
            RestartDecision::CleanExit,
            "clean exit with no credit stays down"
        );
        assert_eq!(restart_decision(None, 1), RestartDecision::Reboot, "signalled adapter reboots on credit");
        assert_eq!(restart_decision(Some(7), 0), RestartDecision::PermanentDown, "credit exhausted marks down");
    }

    #[test]
    fn api_key_lookup_folds_engine_names() {
        let mut secrets = BTreeMap::new();
        secrets.insert("AANKH_ENGINE_API_KEY_BASALT_0".to_owned(), "sekret".to_owned());
        secrets.insert("AANKH_ENGINE_API_KEY_EMPTY".to_owned(), String::new());
        assert_eq!(engine_api_key(&secrets, "basalt-0").as_deref(), Some("sekret"));
        assert_eq!(engine_api_key(&secrets, "EMPTY"), None, "empty values are no key");
        assert_eq!(engine_api_key(&secrets, "missing"), None);
    }

    #[test]
    fn token_is_64_hex_chars() {
        let token = random_token();
        assert_eq!(token.len(), 64);
        assert!(token.chars().all(|ch| ch.is_ascii_hexdigit()), "token was {token}");
        assert_ne!(token, random_token(), "tokens differ");
    }

    async fn spawns_after_polling(name: &str, exit_code: i32, handshake: bool) -> Option<usize> {
        use std::os::unix::fs::PermissionsExt;

        let base = std::env::temp_dir().join(format!("aankh-supervisor-{name}-{}", std::process::id()));
        let script = base.with_extension("sh");
        let count = base.with_extension("count");
        let _ = std::fs::remove_file(&count);

        let config = EngineConfig {
            name: name.to_owned(),
            profile: "basalt".to_owned(),
            mode: adapter::contract::EngineMode::Attach,
            executable: None,
            args: vec![],
            address: Some("http://127.0.0.1:1".to_owned()),
            ready_timeout_secs: None,
            models: vec![],
        };
        let line = if handshake {
            Handshake {
                contract: adapter::contract::CONTRACT_VERSION,
                profile: "basalt".to_owned(),
                mode: adapter::contract::EngineMode::Attach,
                engine: name.to_owned(),
                pid: 1,
                engine_pid: None,
                port: 1,
                engine_port: None,
                models: vec![],
                capabilities: vec![],
            }
            .to_line()
            .ok()?
        } else {
            String::new()
        };
        let body = format!(
            "#!/bin/sh\nread -r spec\necho x >> '{}'\nprintf '%s' '{line}'\nexit {exit_code}\n",
            count.display()
        );
        std::fs::write(&script, body).ok()?;
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).ok()?;

        let mut slot = EngineSlot {
            spec: config.to_spec(None),
            config,
            child: None,
            client: None,
            started_at: None,
            restarts_left: MAX_ADAPTER_RESTARTS,
            down_alerted: false,
            down: false,
            engine_pid: None,
            port: None,
            token: None,
            ready: false,
        };
        let mut records = Vec::new();
        for _ in 0..12 {
            poll_slot(&script, &mut slot, &mut records).await;
            if let Some(child) = slot.child.as_mut() {
                child.wait().await.ok()?;
            }
        }
        let spawns = std::fs::read_to_string(&count).ok()?.lines().count();
        let _ = std::fs::remove_file(&script);
        let _ = std::fs::remove_file(&count);
        Some(spawns)
    }

    #[tokio::test]
    async fn permanently_down_engine_is_not_respawned() {
        assert_eq!(spawns_after_polling("permanent", EXIT_PERMANENT, true).await, Some(1));
    }

    #[tokio::test]
    async fn engine_out_of_restart_credit_is_not_respawned() {
        assert_eq!(spawns_after_polling("crashing", 1, true).await, Some(MAX_ADAPTER_RESTARTS + 1));
        assert_eq!(spawns_after_polling("unstartable", 1, false).await, Some(MAX_ADAPTER_RESTARTS));
    }

    #[test]
    fn adapter_bin_prefers_explicit_path() {
        assert_eq!(
            resolve_adapter_bin(Some(Path::new("/opt/aankh/aankh-adapter"))),
            PathBuf::from("/opt/aankh/aankh-adapter")
        );
        let resolved = resolve_adapter_bin(None);
        assert!(resolved.ends_with("aankh-adapter"), "resolved was {:?}", resolved.display());
    }
}
