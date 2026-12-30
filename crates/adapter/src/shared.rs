use std::borrow::Cow;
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

use crate::contract;
use crate::contract::AdapterEvent;
use crate::contract::CONTRACT_VERSION;
use crate::contract::EngineMode;
use crate::contract::EngineProfile;
use crate::contract::EngineSpec;
use crate::contract::ExitInfo;
use crate::contract::Handshake;
use crate::contract::ModelSpec;
use aankh_protocol::telemetry::EngineRecord;
use aankh_protocol::telemetry::HealthRecord;
use aankh_protocol::telemetry::ModelInfo;
use aankh_protocol::telemetry::ModelState;
use aankh_protocol::telemetry::REASON_ENGINE_DEAD;
use aankh_protocol::telemetry::REASON_ENGINE_UNREACHABLE;
use aankh_protocol::telemetry::REASON_READY_TIMEOUT;
use aankh_protocol::telemetry::REASON_SPAWN_FAILED_PERMANENT;
use aankh_protocol::telemetry::Readiness;

use crate::profiles;

pub const STATS_WINDOW_MS: u64 = 30_000;

const STABLE_UPTIME: Duration = Duration::from_secs(60);

const READY_POLL: Duration = Duration::from_millis(500);

const WATCHDOG_POLL: Duration = Duration::from_secs(2);
const WATCHDOG_FAILURES: u8 = 3;

const GRACEFUL_SHUTDOWN: Duration = Duration::from_secs(15);

const ENGINE_CALL_TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) const IDLE_TIMEOUT: Duration = Duration::from_secs(600);

pub(crate) const MAX_RESPONSE_BYTES: usize = 8 * 1024 * 1024;

pub(crate) async fn response_bytes(mut response: reqwest::Response) -> Result<Vec<u8>> {
    if response.content_length().is_some_and(|length| length > MAX_RESPONSE_BYTES as u64) {
        anyhow::bail!("response exceeds {MAX_RESPONSE_BYTES} bytes");
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.context("read response body")? {
        if chunk.len() > MAX_RESPONSE_BYTES.saturating_sub(body.len()) {
            anyhow::bail!("response exceeds {MAX_RESPONSE_BYTES} bytes");
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

pub(crate) async fn response_json<T: serde::de::DeserializeOwned>(response: reqwest::Response) -> Result<T> {
    let body = response_bytes(response).await?;
    serde_json::from_slice(&body).context("decode response JSON")
}

pub(crate) const LOOPBACK: &str = "127.0.0.1";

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

#[derive(Debug, Clone, Copy)]
pub(crate) enum EngineHealth {
    Ready,
    Loading(Option<f64>),
    Unreachable,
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

pub(crate) fn rates_of(entries: &VecDeque<RequestTiming>, now_ms: u64) -> (Option<f64>, Option<f64>) {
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

pub(crate) fn rate_f64(value: u64) -> f64 {
    serde_json::Number::from(value).as_f64().unwrap_or_default()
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

pub(crate) fn u64_from_f64(value: f64) -> Option<u64> {
    if value.is_finite() && value >= 0.0 {
        format!("{value:.0}").parse::<u64>().ok()
    } else {
        None
    }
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

pub(crate) struct EngineState {
    pub verdict: Verdict,
    pub child_running: bool,
    pub retries_left: usize,
    pub ready_since: Option<Instant>,
}

pub(crate) struct Shared {
    pub profile: EngineProfile,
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
    pub alias_map: Mutex<HashMap<String, String>>,
    pub instance_refs: Mutex<HashMap<String, String>>,
    pub next_id: AtomicU64,
}

impl Shared {
    pub(crate) fn new(profile: EngineProfile, spec: EngineSpec, token: String, endpoint: String) -> Result<Self> {
        let mut builder = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(CONNECT_TIMEOUT)
            .read_timeout(IDLE_TIMEOUT);
        let engine_base = if let Some(path) = endpoint.strip_prefix("unix://") {
            builder = builder.unix_socket(path);
            "http://localhost".to_owned()
        } else {
            endpoint
        };
        let http = builder.build().context("build engine client")?;
        Ok(Self {
            profile,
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
            alias_map: Mutex::new(HashMap::new()),
            instance_refs: Mutex::new(HashMap::new()),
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
        self.engine_work_request(method, path).timeout(ENGINE_CALL_TIMEOUT)
    }

    pub fn engine_work_request(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        let mut builder = self.http.request(method, format!("{}{path}", self.engine_base));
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

pub(crate) async fn run(profile: EngineProfile, spec: &EngineSpec, token: &str) -> ExitCode {
    match spec.mode {
        EngineMode::Spawn => run_spawn(profile, spec, token).await,
        EngineMode::Attach => run_attach(profile, spec, token).await,
    }
}

async fn run_spawn(profile: EngineProfile, spec: &EngineSpec, token: &str) -> ExitCode {
    let socket_profile = matches!(profile, EngineProfile::LlamaCpp | EngineProfile::Vllm);
    let explicit_tcp = socket_profile
        && spec
            .args
            .iter()
            .any(|arg| matches!(arg.split('=').next(), Some("--host" | "--port" | "--reuse-port")));
    let engine_port = if socket_profile && !explicit_tcp {
        0
    } else {
        match free_port() {
            Ok(port) => port,
            Err(error) => {
                tracing::error!("allocate engine port: {error}");
                return ExitCode::from(EXIT_PERMANENT);
            }
        }
    };
    if explicit_tcp {
        tracing::warn!(engine = %spec.engine, "explicit engine network options require TCP; local users can access or impersonate the engine");
    }
    let socket_dir = if profile == EngineProfile::Basalt || (socket_profile && !explicit_tcp) {
        match PrivateSocketDir::new() {
            Ok(dir) => Some(dir),
            Err(error) => {
                tracing::error!("allocate private engine socket: {error}");
                return ExitCode::from(EXIT_PERMANENT);
            }
        }
    } else {
        None
    };
    let socket = if socket_profile && !explicit_tcp {
        socket_dir.as_ref().map(|dir| dir.0.join("engine.sock"))
    } else {
        None
    };
    let config_path = match profiles::write_spawn_config(profile, spec, engine_port, socket_dir.as_ref().map(|dir| dir.0.as_path())) {
        Ok(path) => path,
        Err(error) => {
            tracing::error!("write generated config: {error}");
            return ExitCode::from(EXIT_PERMANENT);
        }
    };
    let _config_cleanup = GeneratedConfig(config_path.clone());
    let endpoint = socket
        .as_ref()
        .map_or_else(|| format!("http://127.0.0.1:{engine_port}"), |path| format!("unix://{}", path.display()));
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

    let shared = match Shared::new(profile, spec.clone(), token.to_owned(), endpoint) {
        Ok(shared) => Arc::new(shared),
        Err(error) => {
            tracing::error!("{error}");
            return ExitCode::from(EXIT_PERMANENT);
        }
    };

    let mut child = match profiles::spawn_command(profile, spec, engine_port, config_path.as_deref(), socket.as_deref()) {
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
        profile: profile.name().to_owned(),
        mode: EngineMode::Spawn,
        engine: spec.engine.clone(),
        pid: std::process::id(),
        engine_pid,
        port: data_port,
        engine_port: socket.is_none().then_some(engine_port),
        models: spec_models(&spec.models),
        capabilities: profiles::capabilities(profile, EngineMode::Spawn, false),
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

    let lifecycle = tokio::spawn(supervise_engine(shared.clone(), child, config_path, engine_port, socket, shutdown_rx.clone()));
    let code = crate::server::serve(shared.clone(), listener, shutdown_rx).await;
    let _ = shutdown_task.await;
    let _ = lifecycle.await;
    code
}

async fn run_attach(profile: EngineProfile, spec: &EngineSpec, token: &str) -> ExitCode {
    let endpoint = match spec.address.as_deref().unwrap_or_default().strip_prefix("unix://") {
        Some(path) => match validate_private_socket(Path::new(path)) {
            Ok(path) => format!("unix://{}", path.display()),
            Err(error) => {
                tracing::error!("insecure engine socket: {error}");
                return ExitCode::from(EXIT_PERMANENT);
            }
        },
        None => spec.address.clone().unwrap_or_default(),
    };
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
    let shared = match Shared::new(profile, spec.clone(), token.to_owned(), endpoint) {
        Ok(shared) => Arc::new(shared),
        Err(error) => {
            tracing::error!("{error}");
            return ExitCode::from(EXIT_PERMANENT);
        }
    };

    let models = fetch_models(&shared).await.unwrap_or_default();
    let router = profiles::router_mode(profile, &shared).await;
    let handshake = Handshake {
        contract: CONTRACT_VERSION,
        profile: profile.name().to_owned(),
        mode: EngineMode::Attach,
        engine: spec.engine.clone(),
        pid: std::process::id(),
        engine_pid: None,
        port: data_port,
        engine_port: None,
        models,
        capabilities: profiles::capabilities(profile, EngineMode::Attach, router),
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

async fn supervise_engine(
    shared: Arc<Shared>,
    mut child: tokio::process::Child,
    config_path: Option<PathBuf>,
    engine_port: u16,
    socket: Option<PathBuf>,
    mut shutdown: watch::Receiver<bool>,
) {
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
                match wait_for_exit_or_shutdown(&shared, &mut child, &mut shutdown).await {
                    ExitOrShutdown::Shutdown => {
                        graceful_stop(&mut child).await;
                        return;
                    }
                    ExitOrShutdown::Exited(status) => {
                        let code = status.code();
                        shared.diag.record_exit(exit_info(status));
                        tracing::warn!(engine = %shared.spec.engine, code, "engine exited");
                    }
                    ExitOrShutdown::Unresponsive => {
                        tracing::warn!(engine = %shared.spec.engine, "engine watchdog detected an unresponsive process");
                        graceful_stop(&mut child).await;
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
                graceful_stop(&mut child).await;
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
        if let Some(socket) = &socket
            && let Err(error) = std::fs::remove_file(socket)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            tracing::error!(%error, "remove stale engine socket");
            lock(&shared.state).verdict = Verdict::Down(REASON_SPAWN_FAILED_PERMANENT);
            return;
        }
        match profiles::spawn_command(shared.profile, &shared.spec, engine_port, config_path.as_deref(), socket.as_deref()) {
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
    Unresponsive,
    Shutdown,
}

async fn wait_for_exit_or_shutdown(shared: &Shared, child: &mut tokio::process::Child, shutdown: &mut watch::Receiver<bool>) -> ExitOrShutdown {
    let mut interval = tokio::time::interval(WATCHDOG_POLL);
    let mut failures = 0u8;
    loop {
        tokio::select! {
            _ = shutdown.changed() => return ExitOrShutdown::Shutdown,
            _ = interval.tick() => {
                if let Ok(Some(status)) = child.try_wait() {
                    return ExitOrShutdown::Exited(status);
                }
                match query_engine_health(shared).await {
                    EngineHealth::Unreachable => {
                        failures += 1;
                        if failures >= WATCHDOG_FAILURES { return ExitOrShutdown::Unresponsive; }
                    }
                    EngineHealth::Ready | EngineHealth::Loading(_) => failures = 0,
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
    listener.local_addr().map(|address| address.port())
}

struct GeneratedConfig(Option<PathBuf>);

impl Drop for GeneratedConfig {
    fn drop(&mut self) {
        if let Some(path) = &self.0 {
            let _ = std::fs::remove_file(path.with_extension("key"));
            let _ = std::fs::remove_file(path);
        }
    }
}

struct PrivateSocketDir(PathBuf);

impl PrivateSocketDir {
    fn new() -> Result<Self> {
        use std::os::unix::fs::DirBuilderExt;
        let root = std::fs::canonicalize("/tmp").context("resolve temporary directory")?;
        validate_socket_ancestors(&root)?;
        for attempt in 0..128 {
            let path = root.join(format!("aankh-{}-{}-{attempt}", std::process::id(), contract::now_ms()));
            match std::fs::DirBuilder::new().mode(0o700).create(&path) {
                Ok(()) => return Ok(Self(path)),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error).context("create private socket directory"),
            }
        }
        anyhow::bail!("could not allocate a private socket directory")
    }
}

impl Drop for PrivateSocketDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(self.0.join("engine.sock"));
        let _ = std::fs::remove_dir(&self.0);
    }
}

fn validate_socket_ancestors(path: &Path) -> Result<()> {
    use std::os::unix::fs::MetadataExt;
    let uid = nix::unistd::geteuid().as_raw();
    for directory in path.ancestors() {
        let meta = std::fs::metadata(directory).context("inspect socket directory")?;
        let mode = meta.mode();
        let safe_owner = meta.uid() == uid || meta.uid() == 0;
        let writable = mode & 0o022 != 0;
        let protected_sticky = meta.uid() == 0 && mode & 0o1000 != 0;
        if !meta.is_dir() || !safe_owner || (writable && !protected_sticky) {
            anyhow::bail!("socket directory ancestry is writable by other users");
        }
    }
    Ok(())
}

fn validate_private_socket(path: &Path) -> Result<PathBuf> {
    use std::os::unix::fs::FileTypeExt;
    use std::os::unix::fs::MetadataExt;
    let path = std::fs::canonicalize(path).context("resolve engine socket")?;
    let parent = path.parent().context("socket has no parent directory")?;
    validate_socket_ancestors(parent)?;
    let directory = std::fs::metadata(parent).context("inspect private socket directory")?;
    if directory.uid() != nix::unistd::geteuid().as_raw() || directory.mode() & 0o077 != 0 {
        anyhow::bail!("engine socket must be in an owner-only directory");
    }
    let socket = std::fs::metadata(&path).context("inspect engine socket")?;
    if !socket.file_type().is_socket() || socket.uid() != directory.uid() {
        anyhow::bail!("engine socket must be owned by the current user");
    }
    Ok(path)
}

pub(crate) fn engine_command(program: &str) -> std::process::Command {
    let mut command = std::process::Command::new(program);
    command
        .env_remove(crate::contract::TOKEN_ENV)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    command
}

pub(crate) fn spawn_engine(command: std::process::Command, engine: &str) -> Result<tokio::process::Child> {
    let mut command = tokio::process::Command::from(command);
    command.kill_on_drop(true);
    command.spawn().with_context(|| format!("spawn engine {engine}"))
}

pub(crate) fn first_model_path(spec: &EngineSpec) -> Option<&str> {
    spec.models.first().map(|model| model.path.as_str())
}

pub(crate) fn spec_models(models: &[ModelSpec]) -> Vec<ModelInfo> {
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

pub(crate) fn config_name<'a>(spec: &'a EngineSpec, engine_name: &'a str) -> Cow<'a, str> {
    match spec
        .models
        .iter()
        .find(|model| model.path == engine_name)
        .and_then(|model| model.alias.as_deref())
    {
        Some(alias) => Cow::Borrowed(alias),
        None => Cow::Borrowed(engine_name),
    }
}

pub(crate) async fn query_engine_health(shared: &Shared) -> EngineHealth {
    profiles::health_probe(shared.profile, shared).await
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
    let mut requests_waiting = None;
    let mut models = Vec::new();
    if reachable {
        let metrics = match fetch_engine_metrics_text(shared).await {
            Ok(text) => parse_prometheus(&text),
            Err(_) => HashMap::new(),
        };
        kv = profiles::parse_kv(shared.profile, &metrics);
        let counts = profiles::request_counts(shared.profile, shared, &metrics).await;
        requests_running = counts.0;
        requests_waiting = counts.1;
        models = fetch_models(shared).await.unwrap_or_default();
    }

    let (decode_tok_per_sec, prompt_tok_per_sec) = shared.stats.rates(contract::now_ms());
    EngineRecord {
        engine: shared.spec.engine.clone(),
        profile: shared.profile.name().to_owned(),
        captured_at_ms: contract::now_ms(),
        health,
        requests_running,
        requests_waiting,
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
    let text = String::from_utf8(response_bytes(response).await.context("engine /metrics body")?).context("engine /metrics is not UTF-8")?;
    if !status.is_success() {
        anyhow::bail!("engine /metrics returned {status}");
    }
    Ok(text)
}

pub(crate) async fn fetch_models(shared: &Shared) -> Result<Vec<ModelInfo>> {
    let mut rows = profiles::engine_models(shared.profile, shared).await?;
    let overrides = lock(&shared.overrides);
    let mut alias_map = lock(&shared.alias_map);
    for row in &mut rows {
        let public = config_name(&shared.spec, &row.name).into_owned();
        if public != row.name {
            alias_map.insert(public.clone(), row.name.clone());
        }
        row.name = public;
        if let Some(state) = overrides.get(&row.name) {
            row.state = *state;
        }
    }
    Ok(rows)
}

pub(crate) async fn fetch_engine_models(shared: &Shared) -> Result<Vec<ModelInfo>> {
    profiles::engine_models(shared.profile, shared).await
}

pub(crate) fn record_response(shared: &Shared, value: &serde_json::Value, elapsed: Duration) {
    let now = contract::now_ms();
    if let Some(timing) = profiles::extract_timing(shared.profile, value, now) {
        shared.stats.record(timing);
        return;
    }
    let Some(usage) = value.get("usage") else {
        return;
    };
    let Some(completion) = usage.get("completion_tokens").and_then(serde_json::Value::as_u64) else {
        return;
    };
    let prompt = usage.get("prompt_tokens").and_then(serde_json::Value::as_u64).unwrap_or(0);
    record_wall_clock(shared, prompt, completion, elapsed);
}

pub(crate) fn record_wall_clock(shared: &Shared, prompt_tokens: u64, completion_tokens: u64, elapsed: Duration) {
    if completion_tokens == 0 {
        return;
    }
    let decode_ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX).max(1);
    shared.stats.record(RequestTiming {
        at_ms: contract::now_ms(),
        prompt_tokens,
        prompt_ms: 0,
        completion_tokens,
        decode_ms,
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn private_socket_validation_rejects_world_accessible_parent() -> Result<()> {
        use std::os::unix::fs::PermissionsExt;
        let dir = PrivateSocketDir::new()?;
        let socket = dir.0.join("engine.sock");
        let _listener = tokio::net::UnixListener::bind(&socket)?;
        anyhow::ensure!(
            std::fs::metadata(&dir.0)?.permissions().mode().trailing_zeros() >= 6,
            "socket directory is accessible to other users"
        );
        anyhow::ensure!(validate_private_socket(&socket)? == socket, "private socket was rejected");
        std::fs::set_permissions(&dir.0, std::fs::Permissions::from_mode(0o755))?;
        anyhow::ensure!(validate_private_socket(&socket).is_err(), "world-readable socket directory was accepted");
        std::fs::set_permissions(&dir.0, std::fs::Permissions::from_mode(0o777))?;
        anyhow::ensure!(
            validate_private_socket(&socket).is_err(),
            "a socket in an attacker-writable directory can be impersonated"
        );
        std::fs::set_permissions(&dir.0, std::fs::Permissions::from_mode(0o700))?;
        Ok(())
    }

    #[tokio::test]
    async fn response_limit_applies_without_content_length() -> Result<()> {
        use tokio::io::AsyncReadExt;
        use tokio::io::AsyncWriteExt;
        let listener = tokio::net::TcpListener::bind((LOOPBACK, 0)).await?;
        let address = listener.local_addr()?;
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await?;
            let mut request = Vec::new();
            while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                if socket.read_buf(&mut request).await? == 0 {
                    return Err(std::io::ErrorKind::UnexpectedEof.into());
                }
            }
            socket.write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n").await?;
            let block = [b'x'; 16384];
            for _ in 0..=(MAX_RESPONSE_BYTES / block.len()) {
                if socket.write_all(&block).await.is_err() {
                    break;
                }
            }
            Ok::<(), std::io::Error>(())
        });
        let response = reqwest::Client::new().get(format!("http://{address}/")).send().await?;
        let error = response_bytes(response).await.err().context("oversized response accepted")?;
        anyhow::ensure!(error.to_string().contains("exceeds"), "unexpected response-size error: {error}");
        server.await??;
        Ok(())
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

    #[tokio::test]
    async fn slow_responses_fail_probes_but_not_work_requests() {
        use tokio::io::AsyncReadExt;
        use tokio::io::AsyncWriteExt;

        let dir = PrivateSocketDir::new();
        assert!(dir.is_ok());
        let Ok(dir) = dir else { return };
        let socket_path = dir.0.join("engine.sock");
        let listener = tokio::net::UnixListener::bind(&socket_path);
        assert!(listener.is_ok(), "{listener:?}");
        let Ok(listener) = listener else { return };
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut request = [0u8; 1024];
                    let _ = socket.read(&mut request).await;
                    tokio::time::sleep(ENGINE_CALL_TIMEOUT + Duration::from_millis(500)).await;
                    let _ = socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok").await;
                });
            }
        });

        let spec = EngineSpec {
            contract: CONTRACT_VERSION,
            profile: "generic".to_owned(),
            mode: EngineMode::Attach,
            engine: "slow-engine".to_owned(),
            executable: None,
            args: Vec::new(),
            models: Vec::new(),
            address: Some(format!("unix://{}", socket_path.display())),
            api_key: None,
            ready_timeout_secs: None,
        };
        let built = Shared::new(EngineProfile::Generic, spec, "token".to_owned(), format!("unix://{}", socket_path.display()));
        assert!(built.is_ok(), "shared builds: {:?}", built.as_ref().err());
        let Ok(shared) = built else { return };

        let (probe, work) = tokio::join!(
            shared.engine_request(reqwest::Method::GET, "/health").send(),
            shared.engine_work_request(reqwest::Method::POST, "/v1/completions").send(),
        );
        assert!(probe.is_err_and(|error| error.is_timeout()), "probes stay bounded");
        assert!(work.is_ok(), "slow completions survive: {work:?}");
    }

    #[test]
    fn signal_names_cover_common_terminations() {
        assert_eq!(signal_name(9), "SIGKILL");
        assert_eq!(signal_name(15), "SIGTERM");
        assert_eq!(signal_name(3), "signal 3");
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
    fn wall_clock_fallback_never_fabricates_prompt_rates() {
        let built = Shared::new(
            EngineProfile::Generic,
            EngineSpec {
                contract: CONTRACT_VERSION,
                profile: "generic".to_owned(),
                mode: EngineMode::Attach,
                engine: "test-engine".to_owned(),
                executable: None,
                args: Vec::new(),
                models: Vec::new(),
                address: Some("http://127.0.0.1:1".to_owned()),
                api_key: None,
                ready_timeout_secs: None,
            },
            "token".to_owned(),
            "unix:///tmp/unused.sock".to_owned(),
        );
        assert!(built.is_ok(), "shared builds: {:?}", built.as_ref().err());
        let Ok(shared) = built else { return };
        record_wall_clock(&shared, 10, 128, Duration::from_millis(1000));
        let (decode, prompt) = shared.stats.rates(contract::now_ms());
        let decode = decode.unwrap_or(-1.0);
        assert!((decode - 128.0).abs() < 1e-9, "decode was {decode}");
        assert!(prompt.is_none(), "prompt split stays unknown");
    }
}
