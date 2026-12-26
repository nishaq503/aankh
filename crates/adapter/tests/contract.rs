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
use common::PYTHON;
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
    json!({
        "contract": CONTRACT_VERSION,
        "profile": "basalt",
        "mode": "attach",
        "engine": engine,
        "address": address,
        "models": [
            { "path": "/models/alpha.gguf", "alias": "alpha" },
            { "path": "/models/beta.gguf", "alias": "beta" },
        ],
    })
}

fn spawn_spec(engine: &str, executable: &str, engine_args: &[&str], state_path: &Path) -> Value {
    let mut args: Vec<Value> = vec![json!(FAKE_ENGINE)];
    args.extend(engine_args.iter().map(|arg| json!(arg)));
    args.push(json!("--state"));
    args.push(json!(state_path.to_string_lossy()));
    json!({
        "contract": CONTRACT_VERSION,
        "profile": "basalt",
        "mode": "spawn",
        "engine": engine,
        "executable": executable,
        "args": args,
        "models": [ { "path": "/models/gamma.gguf", "alias": "gamma", "gpu": 0, "kv": 2048, "max_context": 4096 } ],
        "ready_timeout_secs": 20,
    })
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
    let spec = spawn_spec("spawn-engine", PYTHON, &["--models", "gamma", "--stream-chunks", "2"], &state_path);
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
