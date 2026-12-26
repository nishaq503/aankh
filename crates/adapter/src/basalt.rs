use std::collections::HashMap;
use std::collections::VecDeque;
use std::path::Path;
use std::path::PathBuf;
use std::process::ExitCode;
use std::process::ExitStatus;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use anyhow::Context;
use anyhow::Result;
use tokio::sync::broadcast;
use tokio::sync::watch;

use aankh_protocol::telemetry::EngineRecord;
use aankh_protocol::telemetry::HealthRecord;
use aankh_protocol::telemetry::KvUsage;
use aankh_protocol::telemetry::ModelInfo;
use aankh_protocol::telemetry::ModelState;
use aankh_protocol::telemetry::REASON_ENGINE_DEAD;
use aankh_protocol::telemetry::REASON_ENGINE_UNREACHABLE;
use aankh_protocol::telemetry::REASON_READY_TIMEOUT;
use aankh_protocol::telemetry::REASON_SPAWN_FAILED_PERMANENT;
use aankh_protocol::telemetry::Readiness;
use adapter::contract;
use adapter::contract::AdapterEvent;
use adapter::contract::CONTRACT_VERSION;
use adapter::contract::EngineMode;
use adapter::contract::EngineSpec;
use adapter::contract::ExitInfo;
use adapter::contract::Handshake;
use adapter::contract::ModelSpec;

pub const PROFILE: &str = "basalt";

pub const DEFAULT_EXECUTABLE: &str = "basalt";

pub const STATS_WINDOW_MS: u64 = 30_000;

const STABLE_UPTIME: Duration = Duration::from_secs(60);

const READY_POLL: Duration = Duration::from_millis(500);

const GRACEFUL_SHUTDOWN: Duration = Duration::from_secs(15);

const ENGINE_CALL_TIMEOUT: Duration = Duration::from_secs(2);

const DIAG_TAIL_LINES: usize = 50;

const EXIT_PERMANENT: u8 = 3;
const EXIT_TRANSIENT: u8 = 1;

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Verdict {
    Starting,
    Ready,
    Down(&'static str),
}

pub(crate) struct EngineState {
    pub verdict: Verdict,
    pub child_running: bool,
    pub retries_left: usize,
    pub ready_since: Option<Instant>,
}

pub(crate) struct Shared {
    pub spec: EngineSpec,
    pub token: String,
    pub http: reqwest::Client,
    pub engine_base: String,
    pub state: Mutex<EngineState>,
    pub stats: TokenStats,
    pub requests: Mutex<HashMap<String, watch::Sender<bool>>>,
    pub events: broadcast::Sender<AdapterEvent>,
    pub diag: Diagnostics,
    pub overrides: Mutex<HashMap<String, ModelState>>,
    pub next_id: AtomicU64,
}

impl Shared {
    fn new(spec: EngineSpec, token: String, engine_base: String) -> Result<Self> {
        let http = reqwest::Client::builder().no_proxy().build().context("build engine client")?;
        Ok(Self {
            spec,
            token,
            http,
            engine_base,
            state: Mutex::new(EngineState {
                verdict: Verdict::Starting,
                child_running: false,
                retries_left: 1,
                ready_since: None,
            }),
            stats: TokenStats::default(),
            requests: Mutex::new(HashMap::new()),
            events: broadcast::channel(256).0,
            diag: Diagnostics::default(),
            overrides: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(0),
        })
    }

    pub fn mode(&self) -> EngineMode {
        self.spec.mode
    }

    pub fn next_operation_id(&self) -> String {
        let n = self.next_id.fetch_add(1, Ordering::Relaxed);
        format!("op-{n}-{}", contract::now_ms())
    }

    pub fn next_request_id(&self) -> String {
        let n = self.next_id.fetch_add(1, Ordering::Relaxed);
        format!("req-{n}-{}", contract::now_ms())
    }

    pub fn engine_request(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        let mut builder = self.http.request(method, format!("{}{path}", self.engine_base)).timeout(ENGINE_CALL_TIMEOUT);
        if let Some(key) = &self.spec.api_key {
            builder = builder.bearer_auth(key);
        }
        builder
    }

    pub fn register_request(&self, request_id: String, sender: watch::Sender<bool>) {
        lock(&self.requests).insert(request_id, sender);
    }

    pub fn unregister_request(&self, request_id: &str) {
        lock(&self.requests).remove(request_id);
    }

    pub fn signal_abort(&self, request_id: &str) -> bool {
        match lock(&self.requests).remove(request_id) {
            Some(sender) => sender.send(true).is_ok(),
            None => false,
        }
    }
}

pub async fn run(spec: &EngineSpec, token: &str) -> ExitCode {
    match spec.mode {
        EngineMode::Spawn => run_spawn(spec, token).await,
        EngineMode::Attach => run_attach(spec, token).await,
    }
}

async fn run_spawn(spec: &EngineSpec, token: &str) -> ExitCode {
    let engine_port = match free_port() {
        Ok(port) => port,
        Err(error) => {
            tracing::error!("allocate engine port: {error}");
            return ExitCode::from(EXIT_PERMANENT);
        }
    };

    let config_path = std::env::temp_dir().join(format!("aankh-{}-{}.json", spec.engine, std::process::id()));
    let config = generated_config(&spec.models, engine_port);
    if let Err(error) = write_private_json(&config_path, &config) {
        tracing::error!("write generated config {}: {error}", config_path.display());
        return ExitCode::from(EXIT_PERMANENT);
    }

    let engine_base = format!("http://127.0.0.1:{engine_port}");
    let listener = match tokio::net::TcpListener::bind(("127.0.0.1", 0)).await {
        Ok(listener) => listener,
        Err(error) => {
            tracing::error!("bind data plane: {error}");
            return ExitCode::from(EXIT_PERMANENT);
        }
    };
    let data_port = match listener.local_addr() {
        Ok(addr) => addr.port(),
        Err(error) => {
            tracing::error!("data plane address: {error}");
            return ExitCode::from(EXIT_PERMANENT);
        }
    };

    let shared = match Shared::new(spec.clone(), token.to_owned(), engine_base) {
        Ok(shared) => Arc::new(shared),
        Err(error) => {
            tracing::error!("{error}");
            return ExitCode::from(EXIT_PERMANENT);
        }
    };

    let mut child = match spawn_engine(spec, &config_path) {
        Ok(child) => child,
        Err(error) => {
            tracing::error!("spawn engine: {error}");
            return ExitCode::from(EXIT_PERMANENT);
        }
    };
    pipe_engine_output(&shared, &mut child);
    let engine_pid = child.id();

    let handshake = Handshake {
        contract: CONTRACT_VERSION,
        profile: PROFILE.to_owned(),
        mode: EngineMode::Spawn,
        engine: spec.engine.clone(),
        pid: std::process::id(),
        engine_pid,
        port: data_port,
        engine_port: Some(engine_port),
        models: spec_models(&spec.models),
        capabilities: vec![
            "async_load".to_owned(),
            "unload".to_owned(),
            "passthrough".to_owned(),
            "abort".to_owned(),
            "diagnostics".to_owned(),
            "restart_spawned".to_owned(),
        ],
    };
    if let Err(error) = crate::write_handshake(&handshake).await {
        tracing::error!(%error, "handshake delivery failed; the supervisor is gone");
        return ExitCode::from(EXIT_TRANSIENT);
    }

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let shutdown_task = tokio::spawn(async move {
        let _ = wait_for_shutdown_signal().await;
        let _ = shutdown_tx.send(true);
    });

    let lifecycle = tokio::spawn(supervise_engine(shared.clone(), child, config_path, shutdown_rx.clone()));
    let code = crate::server::serve(shared.clone(), listener, shutdown_rx).await;
    let _ = shutdown_task.await;
    let _ = lifecycle.await;
    code
}

async fn run_attach(spec: &EngineSpec, token: &str) -> ExitCode {
    let engine_base = spec.address.clone().unwrap_or_default();
    let listener = match tokio::net::TcpListener::bind(("127.0.0.1", 0)).await {
        Ok(listener) => listener,
        Err(error) => {
            tracing::error!("bind data plane: {error}");
            return ExitCode::from(EXIT_PERMANENT);
        }
    };
    let data_port = match listener.local_addr() {
        Ok(addr) => addr.port(),
        Err(error) => {
            tracing::error!("data plane address: {error}");
            return ExitCode::from(EXIT_PERMANENT);
        }
    };
    let shared = match Shared::new(spec.clone(), token.to_owned(), engine_base) {
        Ok(shared) => Arc::new(shared),
        Err(error) => {
            tracing::error!("{error}");
            return ExitCode::from(EXIT_PERMANENT);
        }
    };

    let models = fetch_models(&shared).await.unwrap_or_default();
    let handshake = Handshake {
        contract: CONTRACT_VERSION,
        profile: PROFILE.to_owned(),
        mode: EngineMode::Attach,
        engine: spec.engine.clone(),
        pid: std::process::id(),
        engine_pid: None,
        port: data_port,
        engine_port: None,
        models,
        capabilities: vec!["passthrough".to_owned(), "abort".to_owned(), "diagnostics".to_owned()],
    };
    if let Err(error) = crate::write_handshake(&handshake).await {
        tracing::error!(%error, "handshake delivery failed; the supervisor is gone");
        return ExitCode::from(EXIT_TRANSIENT);
    }

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let shutdown_task = tokio::spawn(async move {
        let _ = wait_for_shutdown_signal().await;
        let _ = shutdown_tx.send(true);
    });
    let code = crate::server::serve(shared.clone(), listener, shutdown_rx).await;
    let _ = shutdown_task.await;
    code
}

fn spawn_engine(spec: &EngineSpec, config_path: &Path) -> Result<tokio::process::Child> {
    let mut command = tokio::process::Command::new(spec.executable.as_deref().unwrap_or(DEFAULT_EXECUTABLE));
    command
        .args(&spec.args)
        .arg("--config")
        .arg(config_path)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true);
    if let Some(key) = &spec.api_key {
        command.arg("--api-key").arg(key);
    }
    command.spawn().with_context(|| format!("spawn engine {}", spec.engine))
}

fn pipe_engine_output(shared: &Arc<Shared>, child: &mut tokio::process::Child) {
    if let Some(stdout) = child.stdout.take() {
        let diag = shared.diag.clone();
        tokio::spawn(pump_lines(diag, stdout));
    }
    if let Some(stderr) = child.stderr.take() {
        let diag = shared.diag.clone();
        tokio::spawn(pump_lines(diag, stderr));
    }
}

async fn pump_lines(diag: Diagnostics, reader: impl tokio::io::AsyncRead + Unpin) {
    let mut reader = tokio::io::BufReader::new(reader);
    let mut line = String::new();
    loop {
        line.clear();
        match tokio::io::AsyncBufReadExt::read_line(&mut reader, &mut line).await {
            Ok(0) | Err(_) => break,
            Ok(_) => {
                let trimmed = line.trim();
                if !trimmed.is_empty() {
                    diag.push_line(trimmed.to_owned());
                }
            }
        }
    }
}

enum ReadyFailure {
    Timeout,
    Crashed(ExitStatus),
}

enum ReadyOutcome {
    Ready,
    Failed(ReadyFailure),
    Shutdown,
}

async fn supervise_engine(shared: Arc<Shared>, mut child: tokio::process::Child, config_path: PathBuf, mut shutdown: watch::Receiver<bool>) {
    loop {
        if *shutdown.borrow() {
            graceful_stop(&mut child).await;
            return;
        }
        match wait_ready(&shared, &mut child, &mut shutdown).await {
            ReadyOutcome::Ready => {
                {
                    let mut state = lock(&shared.state);
                    state.verdict = Verdict::Ready;
                    state.child_running = true;
                    state.ready_since = Some(Instant::now());
                }
                match wait_for_exit_or_shutdown(&mut child, &mut shutdown).await {
                    ExitOrShutdown::Shutdown => {
                        graceful_stop(&mut child).await;
                        return;
                    }
                    ExitOrShutdown::Exited(status) => {
                        let code = status.code();
                        shared.diag.record_exit(exit_info(status));
                        tracing::warn!(engine = %shared.spec.engine, code, "engine exited");
                    }
                }
                let mut state = lock(&shared.state);
                state.child_running = false;
                let stable = state.ready_since.is_some_and(|since| since.elapsed() > STABLE_UPTIME);
                state.ready_since = None;
                if stable {
                    state.retries_left = 1;
                }
                if state.retries_left == 0 {
                    state.verdict = Verdict::Down(REASON_ENGINE_DEAD);
                    drop(state);
                    tracing::error!(engine = %shared.spec.engine, reason = REASON_ENGINE_DEAD, "restart credit exhausted; engine marked down");
                    return;
                }
                state.retries_left -= 1;
                state.verdict = Verdict::Starting;
                drop(state);
                tracing::warn!(engine = %shared.spec.engine, "engine exited; one-shot restart credit spent");
            }
            ReadyOutcome::Failed(ReadyFailure::Timeout) => {
                if *shutdown.borrow() {
                    graceful_stop(&mut child).await;
                    return;
                }
                let mut state = lock(&shared.state);
                if state.retries_left == 0 {
                    state.verdict = Verdict::Down(REASON_READY_TIMEOUT);
                    drop(state);
                    tracing::error!(engine = %shared.spec.engine, reason = REASON_READY_TIMEOUT, "engine never became ready; marked down");
                    return;
                }
                state.retries_left -= 1;
                state.verdict = Verdict::Starting;
                drop(state);
                tracing::warn!(engine = %shared.spec.engine, "engine never became ready; one-shot restart credit spent");
            }
            ReadyOutcome::Failed(ReadyFailure::Crashed(status)) => {
                if *shutdown.borrow() {
                    graceful_stop(&mut child).await;
                    return;
                }
                let code = status.code();
                shared.diag.record_exit(exit_info(status));
                let mut state = lock(&shared.state);
                if state.retries_left == 0 {
                    state.verdict = Verdict::Down(REASON_ENGINE_DEAD);
                    drop(state);
                    tracing::error!(engine = %shared.spec.engine, code, reason = REASON_ENGINE_DEAD, "engine crashed before ready; marked down");
                    return;
                }
                state.retries_left -= 1;
                state.verdict = Verdict::Starting;
                drop(state);
                tracing::warn!(engine = %shared.spec.engine, code, "engine crashed before ready; one-shot restart credit spent");
            }
            ReadyOutcome::Shutdown => {
                graceful_stop(&mut child).await;
                return;
            }
        }
        match spawn_engine(&shared.spec, &config_path) {
            Ok(respawned) => {
                child = respawned;
                pipe_engine_output(&shared, &mut child);
            }
            Err(error) => {
                let mut state = lock(&shared.state);
                state.verdict = Verdict::Down(REASON_SPAWN_FAILED_PERMANENT);
                drop(state);
                tracing::error!(engine = %shared.spec.engine, %error, reason = REASON_SPAWN_FAILED_PERMANENT, "engine respawn failed permanently");
                return;
            }
        }
    }
}

async fn wait_ready(shared: &Shared, child: &mut tokio::process::Child, shutdown: &mut watch::Receiver<bool>) -> ReadyOutcome {
    let deadline = tokio::time::Instant::now() + shared.spec.ready_timeout();
    let mut interval = tokio::time::interval(READY_POLL);
    loop {
        tokio::select! {
            _ = shutdown.changed() => return ReadyOutcome::Shutdown,
            () = tokio::time::sleep_until(deadline) => return ReadyOutcome::Failed(ReadyFailure::Timeout),
            _ = interval.tick() => {
                if let Ok(Some(status)) = child.try_wait() {
                    return ReadyOutcome::Failed(ReadyFailure::Crashed(status));
                }
                if matches!(query_engine_health(shared).await, EngineHealth::Ready) {
                    return ReadyOutcome::Ready;
                }
            }
        }
    }
}

enum ExitOrShutdown {
    Exited(ExitStatus),
    Shutdown,
}

async fn wait_for_exit_or_shutdown(child: &mut tokio::process::Child, shutdown: &mut watch::Receiver<bool>) -> ExitOrShutdown {
    let mut interval = tokio::time::interval(Duration::from_millis(250));
    loop {
        tokio::select! {
            _ = shutdown.changed() => return ExitOrShutdown::Shutdown,
            _ = interval.tick() => {
                if let Ok(Some(status)) = child.try_wait() {
                    return ExitOrShutdown::Exited(status);
                }
            }
        }
    }
}

async fn graceful_stop(child: &mut tokio::process::Child) {
    if let Some(pid) = child.id()
        && let Ok(pid) = i32::try_from(pid)
    {
        let pid = nix::unistd::Pid::from_raw(pid);
        match nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGTERM) {
            Ok(()) | Err(nix::errno::Errno::ESRCH) => {}
            Err(error) => tracing::warn!(%error, "SIGTERM to engine failed; forcing"),
        }
    }
    let deadline = Instant::now() + GRACEFUL_SHUTDOWN;
    loop {
        match child.try_wait() {
            Ok(Some(_)) | Err(_) => break,
            Ok(None) if Instant::now() >= deadline => {
                child.kill().await.ok();
                let _ = child.wait().await;
                break;
            }
            Ok(None) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
}

fn exit_info(status: ExitStatus) -> ExitInfo {
    use std::os::unix::process::ExitStatusExt;
    ExitInfo {
        code: status.code(),
        signal: status.signal().map(signal_name),
    }
}

fn signal_name(signal: i32) -> String {
    match signal {
        2 => "SIGINT".to_owned(),
        6 => "SIGABRT".to_owned(),
        9 => "SIGKILL".to_owned(),
        11 => "SIGSEGV".to_owned(),
        15 => "SIGTERM".to_owned(),
        other => format!("signal {other}"),
    }
}

async fn wait_for_shutdown_signal() -> Result<()> {
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).context("SIGTERM handler")?;
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt()).context("SIGINT handler")?;
    let received = tokio::select! {
        maybe = terminate.recv() => maybe,
        maybe = interrupt.recv() => maybe,
    };
    match received {
        Some(()) => Ok(()),
        None => anyhow::bail!("signal handler stream closed unexpectedly"),
    }
}

fn free_port() -> std::io::Result<u16> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?.port();
    drop(listener);
    Ok(port)
}

pub(crate) fn generated_config(models: &[ModelSpec], port: u16) -> serde_json::Value {
    let models: Vec<serde_json::Value> = models
        .iter()
        .map(|model| {
            let mut entry = serde_json::json!({ "path": model.path });
            if let Some(alias) = &model.alias {
                entry["alias"] = serde_json::json!(alias);
            }
            if let Some(gpu) = model.gpu {
                entry["gpu"] = serde_json::json!(gpu);
            }
            if let Some(kv) = model.kv {
                entry["kv"] = serde_json::json!(kv);
            }
            if let Some(max_context) = model.max_context {
                entry["max-context"] = serde_json::json!(max_context);
            }
            entry
        })
        .collect();
    serde_json::json!({
        "version": 2,
        "models": models,
        "server": { "port": port },
    })
}

fn write_private_json(path: &Path, value: &serde_json::Value) -> std::io::Result<()> {
    use std::io::Write;
    let mut file = std::fs::File::create(path)?;
    file.write_all(serde_json::to_string_pretty(value)?.as_bytes())?;
    file.write_all(b"\n")?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    }
    Ok(())
}

fn spec_models(models: &[ModelSpec]) -> Vec<ModelInfo> {
    models
        .iter()
        .map(|model| ModelInfo {
            name: model_name(model),
            state: ModelState::NotLoaded,
        })
        .collect()
}

pub(crate) fn model_name(model: &ModelSpec) -> String {
    match &model.alias {
        Some(alias) => alias.clone(),
        None => Path::new(&model.path)
            .file_name()
            .map_or_else(|| model.path.clone(), |name| name.to_string_lossy().into_owned()),
    }
}

pub(crate) enum EngineHealth {
    Ready,
    Loading(Option<f64>),
    Unreachable,
}

pub(crate) async fn query_engine_health(shared: &Shared) -> EngineHealth {
    let response = shared.engine_request(reqwest::Method::GET, "/health").send().await;
    let Ok(response) = response else {
        return EngineHealth::Unreachable;
    };
    let status = response.status().as_u16();
    if status == 200 {
        return EngineHealth::Ready;
    }
    if status == 503 {
        let percent = response
            .json::<serde_json::Value>()
            .await
            .ok()
            .and_then(|value| value.get("load").and_then(|load| load.get("percent")).and_then(serde_json::Value::as_f64));
        return EngineHealth::Loading(percent);
    }
    EngineHealth::Unreachable
}

pub(crate) async fn live_health(shared: &Shared) -> HealthRecord {
    let spawn_down = {
        let state = lock(&shared.state);
        match &state.verdict {
            Verdict::Down(reason) => Some((*reason).to_owned()),
            _ => None,
        }
    };
    if let Some(reason) = spawn_down {
        return HealthRecord::down(&reason);
    }

    match query_engine_health(shared).await {
        EngineHealth::Ready => HealthRecord::ready(),
        EngineHealth::Loading(percent) => HealthRecord::loading(percent),
        EngineHealth::Unreachable => match shared.mode() {
            EngineMode::Attach => HealthRecord::down(REASON_ENGINE_UNREACHABLE),
            EngineMode::Spawn => {
                let running = lock(&shared.state).child_running;
                if running {
                    HealthRecord::loading(None)
                } else {
                    HealthRecord::down(REASON_ENGINE_DEAD)
                }
            }
        },
    }
}

pub(crate) async fn build_record(shared: &Shared) -> EngineRecord {
    let health = live_health(shared).await;
    let reachable = health.readiness != Readiness::Down;

    let mut kv = None;
    let mut requests_running = None;
    let mut models = Vec::new();
    if reachable {
        if let Ok(text) = fetch_engine_metrics_text(shared).await {
            kv = parse_kv(&text);
        }
        if let Ok(count) = fetch_slot_count(shared).await {
            requests_running = Some(count);
        }
        models = fetch_models(shared).await.unwrap_or_default();
    }

    let (decode_tok_per_sec, prompt_tok_per_sec) = shared.stats.rates(contract::now_ms());
    EngineRecord {
        engine: shared.spec.engine.clone(),
        profile: PROFILE.to_owned(),
        captured_at_ms: contract::now_ms(),
        health,
        requests_running,
        requests_waiting: None,
        kv,
        decode_tok_per_sec,
        prompt_tok_per_sec,
        models,
    }
}

async fn fetch_engine_metrics_text(shared: &Shared) -> Result<String> {
    let response = shared
        .engine_request(reqwest::Method::GET, "/metrics")
        .header(reqwest::header::ACCEPT, "text/plain")
        .send()
        .await
        .context("engine /metrics")?;
    let status = response.status();
    let text = response.text().await.context("engine /metrics body")?;
    if !status.is_success() {
        anyhow::bail!("engine /metrics returned {status}");
    }
    Ok(text)
}

async fn fetch_slot_count(shared: &Shared) -> Result<u64> {
    let response = shared.engine_request(reqwest::Method::GET, "/slots").send().await.context("engine /slots")?;
    let status = response.status();
    let value: serde_json::Value = response.json().await.context("engine /slots body")?;
    if !status.is_success() {
        anyhow::bail!("engine /slots returned {status}");
    }
    let slots = match value {
        serde_json::Value::Array(slots) => slots,
        serde_json::Value::Object(_) => value.get("slots").and_then(serde_json::Value::as_array).cloned().unwrap_or_default(),
        _ => Vec::new(),
    };
    u64::try_from(slots.len()).context("slot count exceeds u64")
}

pub(crate) async fn fetch_models(shared: &Shared) -> Result<Vec<ModelInfo>> {
    let mut rows = fetch_engine_models(shared).await?;
    let overrides = lock(&shared.overrides);
    for row in &mut rows {
        if let Some(state) = overrides.get(&row.name) {
            row.state = *state;
        }
    }
    Ok(rows)
}

pub(crate) async fn fetch_engine_models(shared: &Shared) -> Result<Vec<ModelInfo>> {
    let response = shared
        .engine_request(reqwest::Method::GET, "/v1/models")
        .send()
        .await
        .context("engine /v1/models")?;
    let status = response.status();
    let value: serde_json::Value = response.json().await.context("engine /v1/models body")?;
    if !status.is_success() {
        anyhow::bail!("engine /v1/models returned {status}");
    }
    let data = value.get("data").and_then(serde_json::Value::as_array).cloned().unwrap_or_default();
    Ok(data
        .iter()
        .filter_map(|entry| {
            let name = entry.get("id")?.as_str()?.to_owned();
            let state = match entry.get("loaded").and_then(serde_json::Value::as_bool) {
                Some(true) => ModelState::Loaded,
                Some(false) => ModelState::NotLoaded,
                None => ModelState::Unknown,
            };
            Some(ModelInfo { name, state })
        })
        .collect())
}

fn parse_kv(prometheus: &str) -> Option<KvUsage> {
    let metrics = parse_prometheus(prometheus);
    let used = u64_from_f64(*metrics.get("basalt_kv_cache_used_tokens")?)?;
    let capacity = u64_from_f64(*metrics.get("basalt_kv_cache_capacity_tokens")?)?;
    let util_pct = if capacity > 0 {
        Some(rate_f64(used.min(capacity)) / rate_f64(capacity) * 100.0)
    } else {
        None
    };
    Some(KvUsage {
        used_tokens: Some(used),
        capacity_tokens: Some(capacity),
        util_pct,
    })
}

pub(crate) fn parse_prometheus(text: &str) -> HashMap<String, f64> {
    let mut metrics: HashMap<String, f64> = HashMap::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let name_end = line.find(['{', ' ']).unwrap_or(line.len());
        let name = &line[..name_end];
        let rest = line[name_end..].trim_start();
        let value_text = rest.rsplit_once(' ').map_or(rest, |(_, value)| value);
        if let Ok(value) = value_text.parse::<f64>() {
            metrics.entry(name.to_owned()).or_insert(value);
        }
    }
    metrics
}

fn u64_from_f64(value: f64) -> Option<u64> {
    if value.is_finite() && value >= 0.0 {
        format!("{value:.0}").parse::<u64>().ok()
    } else {
        None
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct RequestTiming {
    pub at_ms: u64,
    pub prompt_tokens: u64,
    pub prompt_ms: u64,
    pub completion_tokens: u64,
    pub decode_ms: u64,
}

#[derive(Debug, Default)]
pub(crate) struct TokenStats {
    entries: Mutex<VecDeque<RequestTiming>>,
}

impl TokenStats {
    pub fn record(&self, timing: RequestTiming) {
        let mut entries = lock(&self.entries);
        entries.push_back(timing);
        let cutoff = timing.at_ms.saturating_sub(STATS_WINDOW_MS);
        while entries.front().is_some_and(|entry| entry.at_ms < cutoff) {
            entries.pop_front();
        }
    }

    pub fn rates(&self, now_ms: u64) -> (Option<f64>, Option<f64>) {
        rates_of(&lock(&self.entries), now_ms)
    }
}

fn rates_of(entries: &VecDeque<RequestTiming>, now_ms: u64) -> (Option<f64>, Option<f64>) {
    let cutoff = now_ms.saturating_sub(STATS_WINDOW_MS);
    let mut decode_ms = 0u64;
    let mut decode_tokens = 0u64;
    let mut prompt_ms = 0u64;
    let mut prompt_tokens = 0u64;
    for entry in entries.iter().filter(|entry| entry.at_ms >= cutoff) {
        decode_ms = decode_ms.saturating_add(entry.decode_ms);
        decode_tokens = decode_tokens.saturating_add(entry.completion_tokens);
        prompt_ms = prompt_ms.saturating_add(entry.prompt_ms);
        prompt_tokens = prompt_tokens.saturating_add(entry.prompt_tokens);
    }
    let decode = (decode_ms > 0).then(|| rate_f64(decode_tokens) / rate_f64(decode_ms) * 1000.0);
    let prompt = (prompt_ms > 0).then(|| rate_f64(prompt_tokens) / rate_f64(prompt_ms) * 1000.0);
    (decode, prompt)
}

fn rate_f64(value: u64) -> f64 {
    serde_json::Number::from(value).as_f64().unwrap_or_default()
}

pub(crate) fn extract_timing(value: &serde_json::Value, now_ms: u64) -> Option<RequestTiming> {
    let usage = value.get("usage")?;
    let timings = value.get("timings")?;
    Some(RequestTiming {
        at_ms: now_ms,
        prompt_tokens: usage.get("prompt_tokens")?.as_u64()?,
        completion_tokens: usage.get("completion_tokens")?.as_u64()?,
        prompt_ms: timings.get("prompt_ms")?.as_u64()?,
        decode_ms: timings.get("decode_ms")?.as_u64()?,
    })
}

#[derive(Debug, Default, Clone)]
pub(crate) struct Diagnostics {
    inner: Arc<Mutex<DiagnosticsInner>>,
}

#[derive(Debug, Default)]
struct DiagnosticsInner {
    tail: VecDeque<String>,
    last_exit: Option<ExitInfo>,
    fault_class: Option<String>,
}

impl Diagnostics {
    pub fn push_line(&self, line: String) {
        let mut inner = lock(&self.inner);
        inner.tail.push_back(line);
        while inner.tail.len() > DIAG_TAIL_LINES {
            inner.tail.pop_front();
        }
    }

    pub fn record_exit(&self, exit: ExitInfo) {
        let mut inner = lock(&self.inner);
        inner.fault_class = classify_tail(&inner.tail);
        inner.last_exit = Some(exit);
    }

    pub fn report(&self) -> contract::DiagnosticsReport {
        let inner = lock(&self.inner);
        contract::DiagnosticsReport {
            tail: inner.tail.iter().cloned().collect(),
            last_exit: inner.last_exit.clone(),
            fault_class: inner.fault_class.clone(),
        }
    }
}

fn classify_tail(tail: &VecDeque<String>) -> Option<String> {
    let joined = tail.iter().map(|line| line.to_lowercase()).collect::<Vec<_>>().join("\n");
    if joined.contains("out of memory") || joined.contains("oom") {
        Some("oom".to_owned())
    } else if joined.contains("cuda") {
        Some("cuda_error".to_owned())
    } else if joined.contains("assert") {
        Some("assertion".to_owned())
    } else if joined.contains("panic") {
        Some("panic".to_owned())
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_config_is_version_2_with_hyphenated_max_context() {
        let models = vec![ModelSpec {
            path: "/models/qwen.gguf".to_owned(),
            alias: Some("qwen".to_owned()),
            gpu: Some(0),
            kv: Some(2048),
            max_context: Some(8192),
        }];
        let config = generated_config(&models, 39481);
        assert_eq!(config["version"], serde_json::json!(2));
        assert_eq!(config["models"][0]["path"], serde_json::json!("/models/qwen.gguf"));
        assert_eq!(config["models"][0]["alias"], serde_json::json!("qwen"));
        assert_eq!(config["models"][0]["max-context"], serde_json::json!(8192));
        assert_eq!(config["server"]["port"], serde_json::json!(39481));

        let sparse = generated_config(
            &[ModelSpec {
                path: "/m.gguf".to_owned(),
                alias: None,
                gpu: None,
                kv: None,
                max_context: None,
            }],
            1,
        );
        assert!(sparse["models"][0].get("alias").is_none());
        assert!(sparse["models"][0].get("max-context").is_none());
    }

    #[test]
    fn prometheus_parser_takes_first_value_per_name() {
        let text = "# HELP basalt_kv_cache_used_tokens tokens\n# TYPE basalt_kv_cache_used_tokens gauge\nbasalt_kv_cache_used_tokens 4096\nbasalt_kv_cache_used_tokens 9999\nbasalt_gpu_memory_used_bytes{gpu=\"0\",name=\"x\"} 1.5e3\nnot_a_metric line\n";
        let metrics = parse_prometheus(text);
        let used = metrics.get("basalt_kv_cache_used_tokens").copied().unwrap_or(-1.0);
        assert!((used - 4096.0).abs() < f64::EPSILON, "used was {used}");
        let labeled = metrics.get("basalt_gpu_memory_used_bytes").copied().unwrap_or(-1.0);
        assert!((labeled - 1500.0).abs() < f64::EPSILON, "labeled was {labeled}");
        assert!(!metrics.contains_key("not_a_metric"));
    }

    #[test]
    fn kv_usage_never_fabricates_from_missing_metrics() {
        assert!(parse_kv("basalt_kv_cache_used_tokens 10\n").is_none());
        let kv = parse_kv("basalt_kv_cache_used_tokens 40\nbasalt_kv_cache_capacity_tokens 80\n");
        assert!(kv.is_some());
        let Some(kv) = kv else { return };
        assert_eq!(kv.used_tokens, Some(40));
        assert_eq!(kv.capacity_tokens, Some(80));
        let util = kv.util_pct.unwrap_or(-1.0);
        assert!((util - 50.0).abs() < 1e-9, "util was {util}");
    }

    #[test]
    fn timing_extraction_requires_usage_and_timings() {
        let now = 1_000_000;
        assert!(extract_timing(&serde_json::json!({"usage": {"prompt_tokens": 4}}), now).is_none());
        let value = serde_json::json!({
            "usage": {"prompt_tokens": 64, "completion_tokens": 128},
            "timings": {"prompt_ms": 500, "decode_ms": 1000},
        });
        let timing = extract_timing(&value, now);
        assert!(timing.is_some());
        let Some(timing) = timing else { return };
        assert_eq!(timing.at_ms, now);
        assert_eq!(timing.completion_tokens, 128);
        assert_eq!(timing.decode_ms, 1000);
    }

    #[test]
    fn rolling_rates_sum_tokens_over_window_and_drop_stale() {
        let now = 60_000;
        let entries: VecDeque<RequestTiming> = vec![
            RequestTiming {
                at_ms: 10_000,
                prompt_tokens: 10,
                prompt_ms: 100,
                completion_tokens: 100,
                decode_ms: 1000,
            },
            RequestTiming {
                at_ms: 40_000,
                prompt_tokens: 20,
                prompt_ms: 200,
                completion_tokens: 50,
                decode_ms: 500,
            },
            RequestTiming {
                at_ms: 5_000,
                prompt_tokens: 999,
                prompt_ms: 999,
                completion_tokens: 999,
                decode_ms: 999,
            },
        ]
        .into();
        let (decode, prompt) = rates_of(&entries, now);
        let decode = decode.unwrap_or(-1.0);
        assert!((decode - 100.0).abs() < 1e-9, "decode was {decode}");
        let prompt = prompt.unwrap_or(-1.0);
        assert!((prompt - 100.0).abs() < 1e-9, "prompt was {prompt}");

        let empty: VecDeque<RequestTiming> = VecDeque::new();
        let (decode, prompt) = rates_of(&empty, now);
        assert!(decode.is_none());
        assert!(prompt.is_none());
    }

    #[test]
    fn signal_names_cover_common_terminations() {
        assert_eq!(signal_name(9), "SIGKILL");
        assert_eq!(signal_name(15), "SIGTERM");
        assert_eq!(signal_name(3), "signal 3");
    }

    #[test]
    fn model_name_prefers_alias_then_basename() {
        let aliased = ModelSpec {
            path: "/models/deep/qwen.gguf".to_owned(),
            alias: Some("qwen".to_owned()),
            gpu: None,
            kv: None,
            max_context: None,
        };
        assert_eq!(model_name(&aliased), "qwen");
        let plain = ModelSpec {
            path: "/models/deep/qwen.gguf".to_owned(),
            alias: None,
            gpu: None,
            kv: None,
            max_context: None,
        };
        assert_eq!(model_name(&plain), "qwen.gguf");
    }

    #[test]
    fn fault_classification_reads_the_tail() {
        let mut tail: VecDeque<String> = VecDeque::new();
        tail.push_back("CUDA error: out of memory".to_owned());
        assert_eq!(classify_tail(&tail).as_deref(), Some("oom"));
        tail.clear();
        tail.push_back("llama_assert_failed".to_owned());
        assert_eq!(classify_tail(&tail).as_deref(), Some("assertion"));
        tail.clear();
        assert_eq!(classify_tail(&tail), None);
    }
}
