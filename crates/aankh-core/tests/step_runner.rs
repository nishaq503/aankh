use std::io::Read;
use std::io::Write;
use std::net::TcpListener;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::thread;

use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;

use aankh_core::run::StepRequest;
use aankh_core::step_runner::engine_runner;
use aankh_core::supervisor::EngineView;

struct FakeAdapter {
    port: u16,
    calls: Arc<Mutex<Vec<String>>>,
}

fn start_fake_adapter(name: &str, initial_loaded: bool) -> Result<FakeAdapter> {
    let listener = TcpListener::bind("127.0.0.1:0").with_context(|| format!("bind fake adapter {name}"))?;
    let port = listener.local_addr().context("fake adapter port")?.port();
    let calls: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let loaded = Arc::new(AtomicBool::new(initial_loaded));
    let thread_calls = Arc::clone(&calls);
    let thread_loaded = Arc::clone(&loaded);
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            let Some((method, path, body)) = read_request(&mut stream) else { continue };
            let response = match (method.as_str(), path.as_str()) {
                ("GET", "/models") => {
                    record(&thread_calls, "models".to_owned());
                    let state = if thread_loaded.load(Ordering::SeqCst) { "loaded" } else { "not_loaded" };
                    (
                        "HTTP/1.1 200 OK",
                        format!("{{\"models\":[{{\"name\":\"m\",\"state\":\"{state}\"}},{{\"name\":\"other\",\"state\":\"not_loaded\"}}]}}"),
                    )
                }
                ("POST", "/models/load") => {
                    let model = json_field(&body, "model").unwrap_or_default();
                    record(&thread_calls, format!("load:{model}"));
                    thread_loaded.store(true, Ordering::SeqCst);
                    (
                        "HTTP/1.1 202 Accepted",
                        format!("{{\"operation_id\":\"op-1\",\"model\":\"{model}\",\"resolved\":true}}"),
                    )
                }
                ("POST", "/v1/chat/completions") => {
                    let model = json_field(&body, "model").unwrap_or_else(|| "none".to_owned());
                    record(&thread_calls, format!("chat:{model}"));
                    ("HTTP/1.1 200 OK", "{\"choices\":[{\"message\":{\"content\":\"ok\"}}]}".to_owned())
                }
                _ => ("HTTP/1.1 404 Not Found", "{\"error\":\"not_found\"}".to_owned()),
            };
            let _ = write_response(&mut stream, response.0, &response.1);
        }
    });
    Ok(FakeAdapter { port, calls })
}

fn record(calls: &Mutex<Vec<String>>, entry: String) {
    if let Ok(mut calls) = calls.lock() {
        calls.push(entry);
    }
}

fn calls_of(calls: &Mutex<Vec<String>>) -> Vec<String> {
    match calls.lock() {
        Ok(calls) => calls.clone(),
        Err(_) => Vec::new(),
    }
}

fn json_field(body: &str, field: &str) -> Option<String> {
    let value: serde_json::Value = serde_json::from_str(body).ok()?;
    value.get(field)?.as_str().map(str::to_owned)
}

fn read_request(stream: &mut TcpStream) -> Option<(String, String, String)> {
    let mut buf: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 512];
    loop {
        let count = stream.read(&mut chunk).ok()?;
        if count == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..count]);
        if buf.windows(4).any(|window| window == b"\r\n\r\n") {
            break;
        }
    }
    let head_end = buf.windows(4).position(|window| window == b"\r\n\r\n")? + 4;
    let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
    let mut lines = head.lines();
    let mut parts = lines.next()?.split(' ');
    let method = parts.next()?.to_owned();
    let path = parts.next()?.to_owned();
    let length: usize = lines
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length").then(|| value.trim().to_owned())
        })
        .and_then(|value| value.parse().ok())
        .unwrap_or(0);
    while buf.len() < head_end + length {
        let count = stream.read(&mut chunk).ok()?;
        if count == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..count]);
    }
    let body = String::from_utf8_lossy(&buf[head_end..head_end + length]).into_owned();
    Some((method, path, body))
}

fn write_response(stream: &mut TcpStream, status: &str, body: &str) -> Result<()> {
    write!(
        stream,
        "{status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )?;
    stream.flush().context("flush response")
}

fn view(name: &str, port: u16) -> EngineView {
    EngineView {
        name: name.to_owned(),
        port: Some(port),
        token: Some("t".to_owned()),
        ready: true,
    }
}

fn request(model: Option<&str>, engine: Option<&str>) -> StepRequest {
    StepRequest {
        prompt: "do work".to_owned(),
        context: None,
        model: model.map(str::to_owned),
        engine: engine.map(str::to_owned),
    }
}

#[tokio::test]
async fn runner_targets_the_named_engine() -> Result<()> {
    let adapter_a = start_fake_adapter("a", true)?;
    let adapter_b = start_fake_adapter("b", true)?;
    let views = vec![view("engine-a", adapter_a.port), view("engine-b", adapter_b.port)];
    let runner = engine_runner(Arc::new(Mutex::new(views)));
    let execution = runner(request(None, Some("engine-b"))).await;
    ensure!(execution.error.is_none(), "execution failed: {:?}", execution.error);
    ensure!(execution.output.as_deref() == Some("ok"), "output was {:?}", execution.output);
    let calls_a = calls_of(&adapter_a.calls);
    let calls_b = calls_of(&adapter_b.calls);
    ensure!(calls_a.is_empty(), "engine-a received {calls_a:?}");
    ensure!(calls_b.iter().any(|call| call == "chat:none"), "engine-b calls were {calls_b:?}");
    Ok(())
}

#[tokio::test]
async fn runner_loads_model_before_chat() -> Result<()> {
    let adapter = start_fake_adapter("load", false)?;
    let views = vec![view("engine-a", adapter.port)];
    let runner = engine_runner(Arc::new(Mutex::new(views)));
    let execution = runner(request(Some("m"), Some("engine-a"))).await;
    ensure!(execution.error.is_none(), "execution failed: {:?}", execution.error);
    let calls = calls_of(&adapter.calls);
    let load_at = calls.iter().position(|call| call == "load:m").context("no load call in {calls:?}")?;
    let chat_at = calls.iter().position(|call| call == "chat:m").context("no chat call in {calls:?}")?;
    ensure!(load_at < chat_at, "load happened after chat: {calls:?}");
    Ok(())
}

#[tokio::test]
async fn runner_skips_load_when_model_is_resident() -> Result<()> {
    let adapter = start_fake_adapter("resident", true)?;
    let views = vec![view("engine-a", adapter.port)];
    let runner = engine_runner(Arc::new(Mutex::new(views)));
    let execution = runner(request(Some("m"), Some("engine-a"))).await;
    ensure!(execution.error.is_none(), "execution failed: {:?}", execution.error);
    let calls = calls_of(&adapter.calls);
    ensure!(!calls.iter().any(|call| call.starts_with("load:")), "unexpected load call in {calls:?}");
    ensure!(calls.iter().any(|call| call == "chat:m"), "calls were {calls:?}");
    Ok(())
}

#[tokio::test]
async fn runner_fails_on_unknown_engine() -> Result<()> {
    let adapter = start_fake_adapter("unknown", true)?;
    let views = vec![view("engine-a", adapter.port)];
    let runner = engine_runner(Arc::new(Mutex::new(views)));
    let execution = runner(request(None, Some("ghost"))).await;
    let error = execution.error.context("expected failure")?;
    ensure!(error.contains("ghost"), "error was {error}");
    let calls = calls_of(&adapter.calls);
    ensure!(calls.is_empty(), "ghost engine reached the adapter: {calls:?}");
    Ok(())
}

#[tokio::test]
async fn runner_fails_when_model_is_not_listed() -> Result<()> {
    let adapter = start_fake_adapter("unlisted", false)?;
    let views = vec![view("engine-a", adapter.port)];
    let runner = engine_runner(Arc::new(Mutex::new(views)));
    let execution = runner(request(Some("missing"), Some("engine-a"))).await;
    let error = execution.error.context("expected failure")?;
    ensure!(error.contains("does not list"), "error was {error}");
    let calls = calls_of(&adapter.calls);
    ensure!(!calls.iter().any(|call| call.starts_with("load:")), "unexpected load call in {calls:?}");
    Ok(())
}
