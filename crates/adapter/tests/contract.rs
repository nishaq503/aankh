mod common;

use std::future::Future;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;
use std::time::Instant;

use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use serde_json::Value;
use serde_json::json;
use tokio::io::AsyncBufReadExt;
use tokio::io::AsyncWriteExt;
use tokio::process::Child;
use tokio::process::Command;
use tokio_stream::StreamExt;

use aankh_protocol::telemetry::ModelState;
use aankh_protocol::telemetry::Readiness;
use adapter::client::AdapterClient;
use adapter::contract::CONTRACT_VERSION;
use adapter::contract::EngineMode;
use adapter::contract::Handshake;
use adapter::contract::TOKEN_ENV;

use common::ADAPTER_BIN;
use common::FAKE_ENGINE;
use common::FakeEngine;
use common::free_port;

const EXIT_PERMANENT: i32 = 3;

async fn poll_until<T, F, Fut>(deadline: Duration, mut probe: F) -> Result<Option<T>>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<Option<T>>>,
{
    let start = Instant::now();
    loop {
        if let Some(value) = probe().await? {
            return Ok(Some(value));
        }
        if start.elapsed() >= deadline {
            return Ok(None);
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
}

struct RunningAdapter {
    child: Child,
    handshake: Handshake,
    token: String,
}

impl RunningAdapter {
    fn client(&self) -> Result<AdapterClient> {
        AdapterClient::new(self.handshake.port, &self.token).context("build adapter client")
    }
}

impl Drop for RunningAdapter {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
        if let Some(pid) = self.child.id() {
            let group = nix::unistd::Pid::from_raw(i32::try_from(pid).unwrap_or(i32::MAX));
            let _ = nix::sys::signal::killpg(group, nix::sys::signal::Signal::SIGKILL);
        }
    }
}

async fn start_adapter(spec: &Value, token: &str) -> Result<RunningAdapter> {
    let mut command = Command::new(ADAPTER_BIN);
    command
        .env(TOKEN_ENV, token)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .process_group(0);
    let mut child = command.spawn().context("spawn adapter")?;
    let mut stdin = child.stdin.take().context("adapter stdin pipe")?;
    stdin.write_all(spec.to_string().as_bytes()).await.context("write spec")?;
    stdin.write_all(b"\n").await.context("write spec newline")?;
    drop(stdin);

    let stdout = child.stdout.take().context("adapter stdout pipe")?;
    let mut reader = tokio::io::BufReader::new(stdout);
    let mut line = String::new();
    tokio::time::timeout(Duration::from_secs(30), reader.read_line(&mut line))
        .await
        .context("handshake timeout")?
        .context("read handshake")?;
    let handshake = Handshake::parse(line.trim()).context("parse handshake")?;
    Ok(RunningAdapter {
        child,
        handshake,
        token: token.to_owned(),
    })
}

async fn expect_adapter_exit(spec: &Value, token: &str) -> Result<std::process::ExitStatus> {
    let mut command = Command::new(ADAPTER_BIN);
    command
        .env(TOKEN_ENV, token)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let mut child = command.spawn().context("spawn adapter")?;
    let mut stdin = child.stdin.take().context("adapter stdin pipe")?;
    stdin.write_all(spec.to_string().as_bytes()).await.context("write spec")?;
    stdin.write_all(b"\n").await.context("write spec newline")?;
    drop(stdin);
    let status = tokio::time::timeout(Duration::from_secs(15), child.wait())
        .await
        .context("adapter exit timeout")?
        .context("wait adapter")?;
    Ok(status)
}

fn attach_spec(engine: &str, address: &str) -> Value {
    profile_spec("basalt", engine, address)
}

fn profile_spec(profile: &str, engine: &str, address: &str) -> Value {
    json!({
        "contract": CONTRACT_VERSION,
        "profile": profile,
        "mode": "attach",
        "engine": engine,
        "address": address,
        "models": [
            { "path": "/models/alpha.gguf", "alias": "alpha" },
            { "path": "/models/beta.gguf", "alias": "beta" },
        ],
    })
}

fn spawn_spec(profile: &str, engine: &str, engine_args: &[&str], state_path: &Path) -> Value {
    let mut args: Vec<Value> = engine_args.iter().map(|arg| json!(arg)).collect();
    args.push(json!("--state"));
    args.push(json!(state_path.to_string_lossy()));
    json!({
        "contract": CONTRACT_VERSION,
        "profile": profile,
        "mode": "spawn",
        "engine": engine,
        "executable": FAKE_ENGINE,
        "args": args,
        "models": [ { "path": "/models/gamma.gguf", "alias": "gamma", "gpu": 0, "kv": 2048, "max_context": 4096 } ],
        "ready_timeout_secs": 20,
    })
}

#[tokio::test]
async fn completion_slower_than_the_probe_timeout_succeeds() -> Result<()> {
    let fake = FakeEngine::spawn(&["--models", "alpha", "--completion-delay", "3"]).await?;
    let address = format!("http://127.0.0.1:{}", fake.port);
    let adapter = start_adapter(&attach_spec("slow-engine", &address), "test-token-slow").await?;

    let content = adapter.client()?.chat(Some("alpha"), "hello").await?;
    ensure!(content == "fake response", "completion content: {content}");
    Ok(())
}

#[tokio::test]
async fn attach_conformance_lifecycle() -> Result<()> {
    let mut fake = FakeEngine::spawn(&["--models", "alpha,beta", "--load-delay", "1.2", "--slots", "2"]).await?;
    let address = format!("http://127.0.0.1:{}", fake.port);
    let token = "test-token-attach".to_owned();
    let mut adapter = start_adapter(&attach_spec("test-engine", &address), &token).await?;

    ensure!(
        adapter.handshake.contract == CONTRACT_VERSION,
        "contract version gated: {}",
        adapter.handshake.contract
    );
    ensure!(adapter.handshake.profile == "basalt", "profile is basalt: {}", adapter.handshake.profile);
    ensure!(
        matches!(adapter.handshake.mode, EngineMode::Attach),
        "mode is attach: {:?}",
        adapter.handshake.mode
    );
    ensure!(adapter.handshake.engine == "test-engine", "engine identity: {}", adapter.handshake.engine);
    ensure!(adapter.handshake.engine_pid.is_none(), "attach mode reports no engine pid");
    ensure!(adapter.handshake.port > 0, "data-plane port must be assigned");
    ensure!(
        adapter.handshake.models.len() == 2,
        "spec models surface in the handshake: {:?}",
        adapter.handshake.models
    );

    let client = adapter.client()?;

    let health = client.health().await?;
    ensure!(health.readiness == Readiness::Ready, "engine ready while alive: {:?}", health.readiness);

    let models = client.models().await?;
    ensure!(models.len() == 2, "model listing: {models:?}");
    ensure!(
        models.iter().all(|model| model.state == ModelState::NotLoaded),
        "fresh models are not loaded: {models:?}"
    );

    let events_url = format!("http://127.0.0.1:{}/events", adapter.handshake.port);
    let event_client = reqwest::Client::builder().no_proxy().build().context("build event client")?;
    let event_response = event_client.get(&events_url).bearer_auth(&token).send().await.context("events subscribe")?;
    ensure!(event_response.status().is_success(), "events endpoint reachable");
    let mut events_stream = event_response.bytes_stream();
    let mut event_buffer = String::new();
    let mut collected: Vec<Value> = Vec::new();
    let accepted = client.load_model("alpha").await?;
    ensure!(!accepted.operation_id.is_empty(), "load returns an operation id");
    let deadline = Instant::now() + Duration::from_secs(15);
    while collected.last().and_then(|event| event.get("state")).and_then(Value::as_str) != Some("loaded") {
        ensure!(Instant::now() < deadline, "load never reached a loaded status event: {collected:?}");
        let chunk = tokio::time::timeout(Duration::from_secs(5), events_stream.next())
            .await
            .context("events stalled")?
            .context("events stream ended before loaded")?
            .context("events chunk")?;
        event_buffer.push_str(&String::from_utf8_lossy(&chunk));
        while let Some(position) = event_buffer.find('\n') {
            let line: String = event_buffer.drain(..=position).collect();
            let line = line.trim_end();
            if let Some(payload) = line.strip_prefix("data:") {
                let payload = payload.trim();
                if let Ok(value) = serde_json::from_str::<Value>(payload) {
                    collected.push(value);
                }
            }
        }
    }
    ensure!(collected.len() >= 3, "expected loading + progress + loaded events, got {collected:?}");
    let first = collected.first().context("first event")?;
    let last = collected.last().context("last event")?;
    ensure!(
        first.get("event").and_then(Value::as_str) == Some("status_change"),
        "first event is a status change: {first:?}"
    );
    ensure!(
        first.get("state").and_then(Value::as_str) == Some("loading"),
        "first status is loading: {first:?}"
    );
    ensure!(
        collected.iter().any(|event| event.get("event").and_then(Value::as_str) == Some("progress")),
        "progress events observed during load: {collected:?}"
    );
    ensure!(
        last.get("event").and_then(Value::as_str) == Some("status_change"),
        "last event is a status change: {last:?}"
    );
    ensure!(last.get("state").and_then(Value::as_str) == Some("loaded"), "last status is loaded: {last:?}");

    let models = client.models().await?;
    let alpha = models.iter().find(|model| model.name == "alpha").context("alpha listed")?;
    ensure!(alpha.state == ModelState::Loaded, "alpha loaded after the event stream: {alpha:?}");

    client.unload_model("alpha").await?;
    let unloaded = poll_until(Duration::from_secs(15), || async {
        let models = client.models().await?;
        let alpha = models.iter().find(|model| model.name == "alpha").context("alpha listed")?;
        Ok((alpha.state == ModelState::NotLoaded).then_some(()))
    })
    .await?;
    ensure!(unloaded.is_some(), "alpha returned to not-loaded after unload");

    fake.child.start_kill().context("kill fake engine")?;
    let down = poll_until(Duration::from_secs(15), || async {
        let health = client.health().await?;
        Ok((health.readiness == Readiness::Down).then_some(health))
    })
    .await?
    .context("attached engine death never marked down")?;
    ensure!(
        down.reason.as_deref() == Some("engine_unreachable"),
        "down reason is engine_unreachable: {:?}",
        down.reason
    );
    ensure!(
        adapter.child.try_wait().context("adapter liveness")?.is_none(),
        "adapter stays alive after the engine dies (attach mode never restarts)"
    );
    Ok(())
}

#[tokio::test]
async fn alias_renames_the_engine_reported_id_in_listings() -> Result<()> {
    let fake = FakeEngine::spawn(&["--models", "/models/alpha.gguf"]).await?;
    let address = format!("http://127.0.0.1:{}", fake.port);
    let spec = json!({
        "contract": CONTRACT_VERSION,
        "profile": "basalt",
        "mode": "attach",
        "engine": "alias-engine",
        "address": address,
        "models": [ { "path": "/models/alpha.gguf", "alias": "alpha" } ],
    });
    let adapter = start_adapter(&spec, "alias-token").await?;
    let client = adapter.client()?;
    let models = client.models().await?;
    ensure!(
        models.iter().any(|model| model.name == "alpha"),
        "the configured alias surfaces in the listing: {models:?}"
    );
    ensure!(
        !models.iter().any(|model| model.name == "/models/alpha.gguf"),
        "the alias replaces the raw engine-reported id: {models:?}"
    );
    let record = client.metrics().await?;
    ensure!(
        record.models.iter().any(|model| model.name == "alpha"),
        "the alias surfaces in the telemetry record: {:?}",
        record.models
    );
    Ok(())
}

#[tokio::test]
async fn engines_without_alias_keep_the_engine_reported_id() -> Result<()> {
    let fake = FakeEngine::spawn(&["--models", "/models/alpha.gguf"]).await?;
    let address = format!("http://127.0.0.1:{}", fake.port);
    let spec = json!({
        "contract": CONTRACT_VERSION,
        "profile": "basalt",
        "mode": "attach",
        "engine": "plain-engine",
        "address": address,
        "models": [ { "path": "/models/alpha.gguf" } ],
    });
    let adapter = start_adapter(&spec, "plain-token").await?;
    let models = adapter.client()?.models().await?;
    ensure!(
        models.iter().any(|model| model.name == "/models/alpha.gguf"),
        "no alias configured: the engine-reported id stays visible: {models:?}"
    );
    Ok(())
}

#[tokio::test]
async fn alias_dispatch_translates_to_the_engine_reported_id() -> Result<()> {
    let fake = FakeEngine::spawn(&["--models", "/models/alpha.gguf", "--load-delay", "0.2"]).await?;
    let address = format!("http://127.0.0.1:{}", fake.port);
    let spec = json!({
        "contract": CONTRACT_VERSION,
        "profile": "basalt",
        "mode": "attach",
        "engine": "dispatch-engine",
        "address": address,
        "models": [ { "path": "/models/alpha.gguf", "alias": "alpha" } ],
    });
    let adapter = start_adapter(&spec, "dispatch-token").await?;
    let client = adapter.client()?;
    let accepted = client.load_model("alpha").await?;
    ensure!(!accepted.operation_id.is_empty(), "load returns an operation id");
    let state_client = reqwest::Client::builder().no_proxy().build().context("build state client")?;
    let state_url = format!("http://127.0.0.1:{}/__harness/state", fake.port);
    let loaded = poll_until(Duration::from_secs(15), || async {
        let state: Value = state_client
            .get(&state_url)
            .send()
            .await
            .context("harness state")?
            .json()
            .await
            .context("harness body")?;
        let loaded = state.get("loaded").and_then(Value::as_array).cloned().unwrap_or_default();
        Ok(loaded.contains(&json!("/models/alpha.gguf")).then_some(()))
    })
    .await?;
    ensure!(loaded.is_some(), "the load reached the engine under the engine-reported id, not the alias");
    let settled = poll_until(Duration::from_secs(15), || async {
        let models = client.models().await?;
        let alpha = models.iter().find(|model| model.name == "alpha");
        Ok(alpha.is_some_and(|info| info.state == ModelState::Loaded).then_some(()))
    })
    .await?;
    ensure!(settled.is_some(), "alpha reads loaded under the alias once the load settles");
    client.unload_model("alpha").await?;
    let raw = reqwest::Client::builder().no_proxy().build().context("build raw client")?;
    let response = raw
        .post(format!("http://127.0.0.1:{}/v1/chat/completions", adapter.handshake.port))
        .bearer_auth("dispatch-token")
        .json(&json!({"model": "alpha", "messages": []}))
        .send()
        .await
        .context("chat request")?;
    let value: Value = response.json().await.context("chat body")?;
    ensure!(
        value.get("model").and_then(Value::as_str) == Some("/models/alpha.gguf"),
        "the forwarded completion carries the engine-reported id: {value:?}"
    );
    Ok(())
}

#[tokio::test]
async fn wrong_contract_version_is_permanent_failure() -> Result<()> {
    let mut spec = attach_spec("gate", "http://127.0.0.1:1");
    spec["contract"] = json!(999);
    let status = expect_adapter_exit(&spec, "gate-token").await?;
    ensure!(
        status.code() == Some(EXIT_PERMANENT),
        "bad contract version is permanent (exit 3), got {:?}",
        status.code()
    );
    Ok(())
}

#[tokio::test]
async fn missing_engine_binary_is_permanent_failure() -> Result<()> {
    let spec = json!({
        "contract": CONTRACT_VERSION,
        "profile": "basalt",
        "mode": "spawn",
        "engine": "doomed",
        "executable": "/nonexistent/aankh-conformance-engine",
        "models": [],
    });
    let status = expect_adapter_exit(&spec, "doomed-token").await?;
    ensure!(
        status.code() == Some(EXIT_PERMANENT),
        "spawn failure is permanent (exit 3), got {:?}",
        status.code()
    );
    Ok(())
}

#[tokio::test]
async fn data_plane_requires_bearer_token() -> Result<()> {
    let fake = FakeEngine::spawn(&["--models", "alpha"]).await?;
    let address = format!("http://127.0.0.1:{}", fake.port);
    let adapter = start_adapter(&attach_spec("tok", &address), "right-token").await?;

    let wrong = AdapterClient::new(adapter.handshake.port, "wrong-token").context("build wrong client")?;
    ensure!(wrong.metrics().await.is_err(), "wrong bearer token must be refused");

    let client = reqwest::Client::builder().no_proxy().build().context("build raw client")?;
    let url = format!("http://127.0.0.1:{}/metrics", adapter.handshake.port);
    let response = client.get(&url).send().await.context("unauthenticated metrics")?;
    ensure!(response.status().as_u16() == 401, "missing bearer token is 401, got {}", response.status());
    Ok(())
}

#[tokio::test]
async fn streaming_passthrough_and_mid_stream_abort() -> Result<()> {
    let fake = FakeEngine::spawn(&["--models", "alpha", "--stream-chunks", "40", "--stream-delay", "0.25"]).await?;
    let address = format!("http://127.0.0.1:{}", fake.port);
    let token = "stream-token".to_owned();
    let adapter = start_adapter(&attach_spec("stream", &address), &token).await?;
    let port = adapter.handshake.port;

    let client = reqwest::Client::builder().no_proxy().build().context("build client")?;
    let url = format!("http://127.0.0.1:{port}/v1/chat/completions");
    let response = client
        .post(&url)
        .bearer_auth(&token)
        .json(&json!({"model": "alpha", "stream": true, "messages": []}))
        .send()
        .await
        .context("streaming request")?;
    ensure!(response.status().is_success(), "stream request succeeded: {}", response.status());
    let request_id = response
        .headers()
        .get(adapter::contract::REQUEST_ID_HEADER)
        .context("request id header present")?
        .to_str()
        .context("request id is utf-8")?
        .to_owned();
    ensure!(!request_id.is_empty(), "request id is not empty");

    let mut stream = response.bytes_stream();
    let mut buffer = String::new();
    let mut data_lines = 0usize;
    while data_lines < 2 {
        let chunk = tokio::time::timeout(Duration::from_secs(10), stream.next())
            .await
            .context("stream stalled")?
            .context("stream chunk")?
            .context("stream error")?;
        buffer.push_str(&String::from_utf8_lossy(&chunk));
        while let Some(position) = buffer.find('\n') {
            let line: String = buffer.drain(..=position).collect();
            if line.starts_with("data: ") {
                data_lines += 1;
            }
        }
    }

    let aborted = client
        .post(format!("http://127.0.0.1:{port}/abort/{request_id}"))
        .bearer_auth(&token)
        .send()
        .await
        .context("abort request")?;
    let body: Value = aborted.json().await.context("abort body")?;
    ensure!(body.get("aborted").and_then(Value::as_bool) == Some(true), "abort acknowledged: {body:?}");

    tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(chunk) = stream.next().await {
            if chunk.is_err() {
                break;
            }
        }
    })
    .await
    .context("stream never ended after abort")?;

    let cancelled = poll_until(Duration::from_secs(10), || async {
        let state_client = reqwest::Client::builder().no_proxy().build().context("build state client")?;
        let state_url = format!("http://127.0.0.1:{}/__harness/state", fake.port);
        let state = state_client.get(&state_url).send().await.context("harness state")?;
        let state: Value = state.json().await.context("harness state body")?;
        let count = state.get("cancelled").and_then(Value::as_i64).unwrap_or_default();
        Ok((count >= 1).then_some(count))
    })
    .await?;
    ensure!(cancelled.is_some(), "engine saw the cancelled generation");
    Ok(())
}

#[tokio::test]
async fn metrics_carry_kv_tokens_and_rolling_tok_per_sec() -> Result<()> {
    let fake = FakeEngine::spawn(&["--models", "alpha", "--kv-used", "4096", "--kv-capacity", "8192", "--slots", "2"]).await?;
    let address = format!("http://127.0.0.1:{}", fake.port);
    let token = "metrics-token".to_owned();
    let adapter = start_adapter(&attach_spec("metrics", &address), &token).await?;

    let client = reqwest::Client::builder().no_proxy().build().context("build client")?;
    let url = format!("http://127.0.0.1:{}/v1/chat/completions", adapter.handshake.port);
    let response = client
        .post(&url)
        .bearer_auth(&token)
        .json(&json!({"model": "alpha", "stream": false, "messages": []}))
        .send()
        .await
        .context("buffered completion")?;
    ensure!(response.status().is_success(), "completion succeeded: {}", response.status());
    let body: Value = response.json().await.context("completion body")?;
    ensure!(
        body.get("usage").and_then(|usage| usage.get("completion_tokens")).and_then(Value::as_i64) == Some(128),
        "usage passthrough preserved: {body:?}"
    );

    let record = adapter.client()?.metrics().await?;
    let kv = record.kv.context("kv usage present")?;
    ensure!(kv.used_tokens == Some(4096), "absolute KV tokens: {:?}", kv.used_tokens);
    ensure!(kv.capacity_tokens == Some(8192), "absolute KV capacity: {:?}", kv.capacity_tokens);
    let util = kv.util_pct.context("kv percent present")?;
    ensure!((util - 50.0).abs() < 1e-6, "kv util was {util}");
    let decode = record.decode_tok_per_sec.context("decode tok/s present")?;
    ensure!((decode - 128.0).abs() < 1e-6, "decode tok/s was {decode} (128 tokens / 1000 ms)");
    ensure!(
        record.requests_running == Some(2),
        "in-flight requests from the engine: {:?}",
        record.requests_running
    );
    ensure!(
        record.requests_waiting.is_none(),
        "waiting stays unknown — never fabricated: {:?}",
        record.requests_waiting
    );
    ensure!(!record.models.is_empty(), "per-model rows present");
    Ok(())
}

#[tokio::test]
async fn spawn_mode_generates_config_and_restarts_once() -> Result<()> {
    let port = free_port()?;
    let state_path = std::env::temp_dir().join(format!("aankh-fake-spawn-{}-{port}.json", std::process::id()));
    let _ = std::fs::remove_file(&state_path);
    let spec = spawn_spec("basalt", "spawn-engine", &["--models", "gamma", "--stream-chunks", "2"], &state_path);
    let mut adapter = start_adapter(&spec, "spawn-token").await?;

    ensure!(
        matches!(adapter.handshake.mode, EngineMode::Spawn),
        "mode is spawn: {:?}",
        adapter.handshake.mode
    );
    let engine_pid = adapter.handshake.engine_pid.context("engine pid in spawn mode")?;
    let engine_port = adapter.handshake.engine_port.context("engine port in spawn mode")?;
    ensure!(engine_pid != adapter.handshake.pid, "engine pid differs from the adapter's own pid");

    let config_client = reqwest::Client::builder().no_proxy().build().context("build config client")?;
    let config_url = format!("http://127.0.0.1:{engine_port}/__harness/config");
    let config = poll_until(Duration::from_secs(20), || async {
        let Ok(response) = config_client.get(&config_url).send().await else {
            return Ok(None);
        };
        let Ok(body) = response.json::<Value>().await else {
            return Ok(None);
        };
        Ok(body.get("config").cloned())
    })
    .await?
    .context("generated config never became readable")?;
    ensure!(config.get("version").and_then(Value::as_i64) == Some(2), "basalt config version 2: {config:?}");
    ensure!(
        config
            .get("models")
            .and_then(Value::as_array)
            .and_then(|models| models.first())
            .and_then(|model| model.get("path"))
            .and_then(Value::as_str)
            == Some("/models/gamma.gguf"),
        "model path carried into the generated config: {config:?}"
    );
    ensure!(
        config
            .get("models")
            .and_then(Value::as_array)
            .and_then(|models| models.first())
            .and_then(|model| model.get("max-context"))
            .and_then(Value::as_i64)
            == Some(4096),
        "hyphenated max-context key: {config:?}"
    );
    ensure!(
        config.get("server").and_then(|server| server.get("port")).and_then(Value::as_i64) == Some(i64::from(engine_port)),
        "server.port matches the engine's bound port: {config:?}"
    );

    let client = adapter.client()?;
    let ready = poll_until(Duration::from_secs(30), || async {
        let health = client.health().await?;
        Ok((health.readiness == Readiness::Ready).then_some(()))
    })
    .await?;
    ensure!(ready.is_some(), "spawned engine became ready");

    let crash_client = reqwest::Client::builder().no_proxy().build().context("build crash client")?;
    let crash_url = format!("http://127.0.0.1:{engine_port}/__harness/crash");
    let _ = crash_client.post(&crash_url).send().await;

    let restarted = poll_until(Duration::from_secs(30), || async {
        let Ok(text) = std::fs::read_to_string(&state_path) else {
            return Ok(None);
        };
        let Ok(state) = serde_json::from_str::<Value>(&text) else {
            return Ok(None);
        };
        let started = state.get("engines_started").and_then(Value::as_i64);
        Ok((started == Some(2)).then_some(state))
    })
    .await?
    .context("engine was never restarted after the crash")?;
    ensure!(
        restarted.get("pid").and_then(Value::as_i64) != Some(i64::from(engine_pid)),
        "the restarted engine is a fresh process: {restarted:?}"
    );

    let ready = poll_until(Duration::from_secs(30), || async {
        let health = client.health().await?;
        Ok((health.readiness == Readiness::Ready).then_some(()))
    })
    .await?;
    ensure!(ready.is_some(), "engine ready again after restart");
    ensure!(
        adapter.child.try_wait().context("adapter liveness")?.is_none(),
        "adapter survived the engine crash"
    );
    Ok(())
}

#[tokio::test]
async fn spawned_unresponsive_engine_is_restarted_by_watchdog() -> Result<()> {
    let port = free_port()?;
    let state_path = std::env::temp_dir().join(format!("aankh-fake-watchdog-{}-{port}.json", std::process::id()));
    let spec = spawn_spec("basalt", "watchdog-engine", &["--models", "gamma"], &state_path);
    let mut adapter = start_adapter(&spec, "watchdog-token").await?;
    let engine_port = adapter.handshake.engine_port.context("engine port")?;
    let client = adapter.client()?;
    poll_until(Duration::from_secs(20), || async {
        Ok((client.health().await?.readiness == Readiness::Ready).then_some(()))
    })
    .await?
    .context("engine never became ready")?;
    reqwest::Client::builder()
        .no_proxy()
        .build()?
        .post(format!("http://127.0.0.1:{engine_port}/__harness/unresponsive"))
        .send()
        .await?
        .error_for_status()?;
    let restarted = poll_until(Duration::from_secs(20), || async {
        let state = std::fs::read_to_string(&state_path)
            .ok()
            .and_then(|text| serde_json::from_str::<Value>(&text).ok());
        Ok(state.filter(|state| state.get("engines_started").and_then(Value::as_i64) == Some(2)))
    })
    .await?
    .context("watchdog did not restart the unresponsive process")?;
    ensure!(restarted.get("pid").and_then(Value::as_u64) != adapter.handshake.engine_pid.map(u64::from));
    ensure!(adapter.child.try_wait()?.is_none());
    Ok(())
}

struct ProfileCase {
    profile: &'static str,
    fake_args: &'static [&'static str],
    lifecycle: bool,
    model_state: ModelState,
    kv_used: Option<u64>,
    kv_util: Option<f64>,
    requests_running: Option<u64>,
    requests_waiting: Option<u64>,
}

async fn run_profile_conformance(case: &ProfileCase) -> Result<()> {
    let mut fake_args: Vec<&str> = vec!["--engine", case.profile, "--models", "alpha,beta", "--load-delay", "1.0"];
    fake_args.extend_from_slice(case.fake_args);
    if matches!(case.profile, "basalt" | "llama.cpp") {
        fake_args.push("--slots");
        fake_args.push("2");
    }
    let fake = FakeEngine::spawn(&fake_args).await?;
    let address = format!("http://127.0.0.1:{}", fake.port);
    let token = format!("profile-token-{}", case.profile);
    let adapter = start_adapter(&profile_spec(case.profile, "test-engine", &address), &token).await?;

    ensure!(
        adapter.handshake.profile == case.profile,
        "handshake echoes the profile: {}",
        adapter.handshake.profile
    );
    ensure!(adapter.handshake.port > 0, "data-plane port assigned");

    let caps: Vec<&str> = adapter.handshake.capabilities.iter().map(String::as_str).collect();
    for required in ["passthrough", "abort", "diagnostics"] {
        ensure!(caps.contains(&required), "{} declares {required}: {caps:?}", case.profile);
    }
    if case.lifecycle {
        ensure!(
            caps.contains(&"async_load") && caps.contains(&"unload"),
            "{} declares the model lifecycle: {caps:?}",
            case.profile
        );
        ensure!(!caps.contains(&"pinned"), "{} is not pinned: {caps:?}", case.profile);
    } else {
        ensure!(caps.contains(&"pinned"), "{} declares pinned: {caps:?}", case.profile);
    }

    let client = adapter.client()?;
    let health = client.health().await?;
    ensure!(
        health.readiness == Readiness::Ready,
        "{} ready while alive: {:?}",
        case.profile,
        health.readiness
    );

    let models = client.models().await?;
    ensure!(models.len() == 2, "{} model listing: {models:?}", case.profile);
    ensure!(
        models.iter().all(|model| model.state == case.model_state),
        "{} fresh model state: {models:?}",
        case.profile
    );

    client.diagnostics().await.context("diagnostics endpoint reachable")?;

    let raw = reqwest::Client::builder().no_proxy().build().context("build raw client")?;
    let load_url = format!("http://127.0.0.1:{}/models/load", adapter.handshake.port);
    if case.lifecycle {
        let accepted = client.load_model("alpha").await?;
        ensure!(!accepted.operation_id.is_empty(), "load returns an operation id");
        let loaded = poll_until(Duration::from_secs(20), || async {
            let models = client.models().await?;
            let alpha = models.iter().find(|model| model.name == "alpha").context("alpha listed")?;
            Ok((alpha.state == ModelState::Loaded).then_some(()))
        })
        .await?;
        ensure!(loaded.is_some(), "{} never reached loaded through its own control plane", case.profile);
        client.unload_model("alpha").await?;
        let unloaded = poll_until(Duration::from_secs(20), || async {
            let models = client.models().await?;
            let alpha = models.iter().find(|model| model.name == "alpha").context("alpha listed")?;
            Ok((alpha.state != ModelState::Loaded).then_some(()))
        })
        .await?;
        ensure!(unloaded.is_some(), "{} never left the loaded state after unload", case.profile);
    } else {
        let response = raw
            .post(&load_url)
            .bearer_auth(&token)
            .json(&json!({"model": "alpha"}))
            .send()
            .await
            .context("pinned load probe")?;
        ensure!(response.status().as_u16() == 501, "pinned engine refuses load with 501: {}", response.status());
        let body: Value = response.json().await.context("pinned refusal body")?;
        ensure!(
            body.get("error").and_then(Value::as_str) == Some("pinned_engine"),
            "pinned refusal carries its reason: {body:?}"
        );
    }

    let completions_url = format!("http://127.0.0.1:{}/v1/chat/completions", adapter.handshake.port);
    let response = raw
        .post(&completions_url)
        .bearer_auth(&token)
        .json(&json!({"model": "alpha", "stream": true, "messages": []}))
        .send()
        .await
        .context("stream request")?;
    ensure!(response.status().is_success(), "{} stream status {}", case.profile, response.status());
    let mut stream = response.bytes_stream();
    let mut saw_chunk = false;
    let stream_deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < stream_deadline {
        let Some(chunk) = tokio::time::timeout(Duration::from_secs(5), stream.next()).await.context("stream stalled")? else {
            break;
        };
        let bytes = chunk.context("stream chunk")?;
        let text = String::from_utf8_lossy(&bytes);
        saw_chunk |= text.contains("chunk0");
    }
    ensure!(saw_chunk, "{} streaming passthrough relayed a chunk", case.profile);

    let response = raw
        .post(&completions_url)
        .bearer_auth(&token)
        .json(&json!({"model": "alpha", "stream": false, "messages": []}))
        .send()
        .await
        .context("buffered completion")?;
    ensure!(response.status().is_success(), "{} completion status {}", case.profile, response.status());

    let record = client.metrics().await?;
    ensure!(record.profile == case.profile, "record profile: {}", record.profile);
    ensure!(record.health.readiness == Readiness::Ready, "record health: {:?}", record.health.readiness);
    ensure!(!record.models.is_empty(), "per-model rows present");
    let decode = record
        .decode_tok_per_sec
        .context(format!("{} decode tok/s present (native timings or wall-clock usage)", case.profile))?;
    ensure!(decode > 0.0, "decode tok/s is positive: {decode}");
    match case.kv_used {
        Some(expected) => {
            let kv = record.kv.as_ref().context(format!("{} kv usage present", case.profile))?;
            ensure!(kv.used_tokens == Some(expected), "kv used tokens: {:?}", kv.used_tokens);
        }
        None => ensure!(
            record.kv.as_ref().and_then(|kv| kv.used_tokens).is_none(),
            "{} does not fabricate absolute kv tokens: {:?}",
            case.profile,
            record.kv.as_ref()
        ),
    }
    match case.kv_util {
        Some(expected) => {
            let kv = record.kv.as_ref().context(format!("{} kv utilization present", case.profile))?;
            let util = kv.util_pct.context("kv utilization percent")?;
            ensure!(
                (util - expected).abs() < 1e-6,
                "{} kv utilization was {util}, expected {expected}",
                case.profile
            );
        }
        None => ensure!(
            record.kv.is_none(),
            "{} does not fabricate kv utilization: {:?}",
            case.profile,
            record.kv.as_ref()
        ),
    }
    ensure!(
        record.requests_running == case.requests_running,
        "{} requests_running {:?}, expected {:?}",
        case.profile,
        record.requests_running,
        case.requests_running
    );
    ensure!(
        record.requests_waiting == case.requests_waiting,
        "{} requests_waiting {:?}, expected {:?}",
        case.profile,
        record.requests_waiting,
        case.requests_waiting
    );
    Ok(())
}

#[tokio::test]
async fn parallel_fake_engines_report_their_own_bound_ports() -> Result<()> {
    let (first, second) = tokio::try_join!(FakeEngine::spawn(&["--engine", "basalt"]), FakeEngine::spawn(&["--engine", "ollama"]),)?;
    ensure!(first.port != second.port, "parallel engines must not share a port");
    let client = reqwest::Client::builder().no_proxy().build()?;
    for engine in [&first, &second] {
        let response: Value = client
            .get(format!("http://127.0.0.1:{}/__harness/state", engine.port))
            .send()
            .await?
            .json()
            .await?;
        ensure!(
            response["pid"].as_u64() == engine.child.id().map(u64::from),
            "port must reach its own fake engine"
        );
    }
    Ok(())
}

#[tokio::test]
async fn profile_conformance_basalt() -> Result<()> {
    run_profile_conformance(&ProfileCase {
        profile: "basalt",
        fake_args: &[],
        lifecycle: true,
        model_state: ModelState::NotLoaded,
        kv_used: Some(4096),
        kv_util: Some(50.0),
        requests_running: Some(2),
        requests_waiting: None,
    })
    .await
}

#[tokio::test]
async fn profile_conformance_ollama() -> Result<()> {
    run_profile_conformance(&ProfileCase {
        profile: "ollama",
        fake_args: &[],
        lifecycle: true,
        model_state: ModelState::NotLoaded,
        kv_used: None,
        kv_util: None,
        requests_running: None,
        requests_waiting: None,
    })
    .await
}

#[tokio::test]
async fn profile_conformance_llama_cpp_router() -> Result<()> {
    run_profile_conformance(&ProfileCase {
        profile: "llama.cpp",
        fake_args: &["--router"],
        lifecycle: true,
        model_state: ModelState::NotLoaded,
        kv_used: None,
        kv_util: None,
        requests_running: Some(0),
        requests_waiting: None,
    })
    .await
}

#[tokio::test]
async fn llama_cpp_empty_router_keeps_model_lifecycle() -> Result<()> {
    let fake = FakeEngine::spawn(&["--engine", "llama.cpp", "--router"]).await?;
    let address = format!("http://127.0.0.1:{}", fake.port);
    let adapter = start_adapter(&profile_spec("llama.cpp", "empty-router", &address), "empty-router-token").await?;
    ensure!(adapter.handshake.capabilities.iter().any(|cap| cap == "async_load"));
    ensure!(adapter.handshake.capabilities.iter().any(|cap| cap == "unload"));
    ensure!(adapter.client()?.models().await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn profile_conformance_llama_cpp_single_model() -> Result<()> {
    run_profile_conformance(&ProfileCase {
        profile: "llama.cpp",
        fake_args: &[],
        lifecycle: false,
        model_state: ModelState::Loaded,
        kv_used: None,
        kv_util: None,
        requests_running: Some(0),
        requests_waiting: None,
    })
    .await
}

#[tokio::test]
async fn profile_conformance_vllm() -> Result<()> {
    run_profile_conformance(&ProfileCase {
        profile: "vllm",
        fake_args: &[],
        lifecycle: false,
        model_state: ModelState::Loaded,
        kv_used: None,
        kv_util: Some(50.0),
        requests_running: Some(0),
        requests_waiting: Some(0),
    })
    .await
}

#[tokio::test]
async fn profile_conformance_sglang() -> Result<()> {
    run_profile_conformance(&ProfileCase {
        profile: "sglang",
        fake_args: &[],
        lifecycle: false,
        model_state: ModelState::Loaded,
        kv_used: None,
        kv_util: Some(50.0),
        requests_running: None,
        requests_waiting: None,
    })
    .await
}

#[tokio::test]
async fn profile_conformance_lmstudio() -> Result<()> {
    run_profile_conformance(&ProfileCase {
        profile: "lmstudio",
        fake_args: &[],
        lifecycle: true,
        model_state: ModelState::NotLoaded,
        kv_used: None,
        kv_util: None,
        requests_running: None,
        requests_waiting: None,
    })
    .await
}

#[tokio::test]
async fn profile_conformance_mlx() -> Result<()> {
    run_profile_conformance(&ProfileCase {
        profile: "mlx",
        fake_args: &[],
        lifecycle: false,
        model_state: ModelState::Unknown,
        kv_used: None,
        kv_util: None,
        requests_running: None,
        requests_waiting: None,
    })
    .await
}

#[tokio::test]
async fn profile_conformance_generic_fallback() -> Result<()> {
    run_profile_conformance(&ProfileCase {
        profile: "generic",
        fake_args: &[],
        lifecycle: false,
        model_state: ModelState::Unknown,
        kv_used: None,
        kv_util: None,
        requests_running: None,
        requests_waiting: None,
    })
    .await
}

#[tokio::test]
async fn spawn_flag_injection_is_engine_specific() -> Result<()> {
    let cases: [(&str, Vec<&str>, ModelState); 5] = [
        ("ollama", vec![], ModelState::NotLoaded),
        ("llama.cpp", vec![], ModelState::Loaded),
        ("vllm", vec!["--tensor-parallel-size", "2"], ModelState::Loaded),
        ("sglang", vec!["-m", "sglang.launch_server"], ModelState::Loaded),
        ("mlx", vec![], ModelState::Unknown),
    ];
    for (profile, operator_args, expected_state) in cases {
        let state_path = std::env::temp_dir().join(format!("aankh-spawn-inject-{}.json", profile.replace('.', "-")));
        let _ = std::fs::remove_file(&state_path);
        let mut engine_args: Vec<&str> = vec!["--engine", profile, "--models", "gamma"];
        engine_args.extend_from_slice(&operator_args);
        let spec = spawn_spec(profile, "spawn-inject", &engine_args, &state_path);
        let adapter = start_adapter(&spec, "spawn-inject-token").await?;
        ensure!(
            adapter.handshake.profile == profile,
            "handshake profile for {profile}: {}",
            adapter.handshake.profile
        );
        ensure!(matches!(adapter.handshake.mode, EngineMode::Spawn), "{profile} spawned mode");
        ensure!(adapter.handshake.engine_pid.is_some(), "{profile} reports the engine pid");
        if matches!(profile, "llama.cpp" | "vllm") {
            use std::os::unix::fs::PermissionsExt;
            ensure!(adapter.handshake.engine_port.is_none(), "{profile} must not expose a TCP engine port");
            let state = poll_until(Duration::from_secs(20), || async {
                let Ok(bytes) = std::fs::read(&state_path) else { return Ok(None) };
                Ok(serde_json::from_slice::<Value>(&bytes).ok())
            })
            .await?
            .context("socket engine did not write state")?;
            let socket = state["socket"].as_str().context("missing engine socket")?;
            let parent = Path::new(socket).parent().context("socket has no parent")?;
            let mode = std::fs::metadata(parent)?.permissions().mode();
            ensure!(mode.trailing_zeros() >= 6, "{profile} socket directory is accessible to other users");
        } else {
            ensure!(adapter.handshake.engine_port.is_some(), "{profile} reports the allocated engine port");
        }
        let client = adapter.client()?;
        poll_until(Duration::from_secs(20), || async {
            let health = client.health().await?;
            Ok((health.readiness == Readiness::Ready).then_some(()))
        })
        .await?
        .context(format!("{profile} never became ready after spawn"))?;
        let models = client.models().await?;
        let gamma = models
            .iter()
            .find(|model| model.name == "gamma")
            .context(format!("gamma listed for {profile}"))?;
        ensure!(
            gamma.state == expected_state,
            "{profile} fresh state {:?}, expected {:?}",
            gamma.state,
            expected_state
        );
    }
    Ok(())
}

#[tokio::test]
async fn explicit_engine_network_options_keep_tcp_spawn_available() -> Result<()> {
    for profile in ["llama.cpp", "vllm"] {
        let state_path = std::env::temp_dir().join(format!("aankh-tcp-fallback-{}-{}.json", std::process::id(), profile));
        let _ = std::fs::remove_file(&state_path);
        let spec = spawn_spec(
            profile,
            "tcp-fallback",
            &["--engine", profile, "--models", "gamma", "--host", "127.0.0.1"],
            &state_path,
        );
        let adapter = start_adapter(&spec, "fallback-token").await?;
        ensure!(adapter.handshake.engine_port.is_some(), "{profile} explicit host must retain TCP");
        let client = adapter.client()?;
        poll_until(Duration::from_secs(20), || async {
            let health = client.health().await?;
            Ok((health.readiness == Readiness::Ready).then_some(()))
        })
        .await?
        .context("TCP fallback did not become ready")?;
    }
    Ok(())
}

#[tokio::test]
async fn desktop_and_attach_only_profiles_refuse_spawn() -> Result<()> {
    for profile in ["lmstudio", "generic"] {
        let state_path = std::env::temp_dir().join(format!("aankh-spawn-refuse-{profile}.json"));
        let spec = spawn_spec(profile, "refuse", &["--engine", profile, "--models", "gamma"], &state_path);
        let status = expect_adapter_exit(&spec, "refuse-token").await?;
        ensure!(status.code() == Some(EXIT_PERMANENT), "{profile} spawn refusal exits permanently: {status}");
    }
    Ok(())
}

#[tokio::test]
async fn unknown_profile_is_a_permanent_failure() -> Result<()> {
    let spec = profile_spec("no-such-engine", "gate", "http://127.0.0.1:1");
    let status = expect_adapter_exit(&spec, "gate-token").await?;
    ensure!(status.code() == Some(EXIT_PERMANENT), "unknown profile exits permanently: {status}");
    Ok(())
}
