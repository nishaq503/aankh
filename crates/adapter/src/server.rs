use std::convert::Infallible;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use axum::Json;
use axum::Router;
use axum::body::Bytes;
use axum::extract::OriginalUri;
use axum::extract::Path;
use axum::extract::Request;
use axum::extract::State;
use axum::http::HeaderValue;
use axum::http::StatusCode;
use axum::http::header::AUTHORIZATION;
use axum::http::header::CONTENT_TYPE;
use axum::middleware::Next;
use axum::response::IntoResponse;
use axum::response::Response;
use axum::response::sse::Event;
use axum::response::sse::KeepAlive;
use axum::response::sse::Sse;
use axum::routing::get;
use axum::routing::post;
use futures_core::Stream;
use serde::Deserialize;
use tokio::sync::watch;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::wrappers::ReceiverStream;

use crate::contract::AdapterEvent;
use crate::contract::DiagnosticsReport;
use crate::contract::OperationAccepted;
use crate::contract::REQUEST_ID_HEADER;
use crate::profiles;
use crate::shared::EngineHealth;
use crate::shared::Shared;
use crate::shared::build_record;
use crate::shared::config_name;
use crate::shared::fetch_engine_models;
use crate::shared::fetch_models;
use crate::shared::live_health;
use crate::shared::lock;
use crate::shared::model_name;
use crate::shared::query_engine_health;
use crate::shared::record_response;
use crate::shared::record_wall_clock;
use aankh_protocol::telemetry::EngineRecord;
use aankh_protocol::telemetry::HealthRecord;
use aankh_protocol::telemetry::ModelState;

const MAX_SSE_LINE_BYTES: usize = 256 * 1024;

pub async fn serve(shared: Arc<Shared>, listener: tokio::net::TcpListener, mut shutdown: watch::Receiver<bool>) -> ExitCode {
    let app = Router::new()
        .route("/health", get(health))
        .route("/models", get(models))
        .route("/models/load", post(load_model))
        .route("/models/unload", post(unload_model))
        .route("/events", get(events))
        .route("/metrics", get(metrics))
        .route("/diagnostics", get(diagnostics))
        .route("/abort/{request_id}", post(abort_request))
        .route("/v1/chat/completions", post(passthrough))
        .route("/v1/completions", post(passthrough))
        .layer(axum::middleware::from_fn_with_state(shared.clone(), require_token))
        .with_state(shared);
    let result = axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = shutdown.changed().await;
        })
        .await;
    match result {
        Ok(()) => ExitCode::from(0),
        Err(error) => {
            tracing::error!(%error, "data plane server error");
            ExitCode::from(1)
        }
    }
}

async fn require_token(State(shared): State<Arc<Shared>>, request: Request, next: Next) -> Response {
    let expected = format!("Bearer {}", shared.token);
    let authorized = request
        .headers()
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value == expected);
    if authorized {
        next.run(request).await
    } else {
        error_response(StatusCode::UNAUTHORIZED, "unauthorized", "missing or wrong bearer token")
    }
}

async fn health(State(shared): State<Arc<Shared>>) -> Json<HealthRecord> {
    Json(live_health(&shared).await)
}

async fn models(State(shared): State<Arc<Shared>>) -> Json<serde_json::Value> {
    let listing = fetch_models(&shared).await.unwrap_or_default();
    Json(serde_json::json!({ "models": listing }))
}

async fn metrics(State(shared): State<Arc<Shared>>) -> Json<EngineRecord> {
    Json(build_record(&shared).await)
}

async fn diagnostics(State(shared): State<Arc<Shared>>) -> Json<DiagnosticsReport> {
    Json(shared.diag.report())
}

async fn abort_request(State(shared): State<Arc<Shared>>, Path(request_id): Path<String>) -> Json<serde_json::Value> {
    let aborted = shared.signal_abort(&request_id);
    Json(serde_json::json!({ "aborted": aborted }))
}

async fn events(State(shared): State<Arc<Shared>>) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let receiver = shared.events.subscribe();
    let stream = BroadcastStream::new(receiver)
        .filter_map(Result::ok)
        .filter_map(|event| serde_json::to_string(&event).ok().map(|payload| Ok(Event::default().data(payload))));
    Sse::new(stream).keep_alive(KeepAlive::default())
}

#[derive(Debug, Deserialize)]
struct ModelRequest {
    model: String,
}

async fn load_model(State(shared): State<Arc<Shared>>, Json(body): Json<ModelRequest>) -> Response {
    let model = body.model;
    if let Err(reason) = profiles::load_supported(shared.profile, &shared).await {
        return error_response(StatusCode::NOT_IMPLEMENTED, "pinned_engine", &reason);
    }
    let listing = match fetch_engine_models(&shared).await {
        Ok(listing) => listing,
        Err(error) => return error_response(StatusCode::SERVICE_UNAVAILABLE, "engine_unreachable", &error.to_string()),
    };
    let Some(entry) = listing.iter().find(|entry| config_name(&shared.spec, &entry.name) == model) else {
        return error_response(StatusCode::NOT_FOUND, "unknown_model", &format!("engine does not list {model:?}"));
    };
    let state = entry.state;
    let engine_id = entry.name.clone();
    if matches!(state, ModelState::Loaded | ModelState::Loading) {
        return error_response(StatusCode::CONFLICT, "busy", "model already loaded or loading");
    }

    let operation_id = shared.next_operation_id();
    let resolved = resolved_config(&shared, &model);
    lock(&shared.overrides).insert(model.clone(), ModelState::Loading);
    let _ = shared.events.send(AdapterEvent::StatusChange {
        model: model.clone(),
        state: ModelState::Loading,
        detail: None,
    });
    tokio::spawn(run_load_operation(shared.clone(), model.clone(), engine_id));
    (StatusCode::ACCEPTED, Json(OperationAccepted { operation_id, model, resolved })).into_response()
}

enum LoadPoll {
    Loaded,
    Pending(Option<f64>),
    Failed(&'static str, String),
}

async fn run_load_operation(shared: Arc<Shared>, model: String, engine_id: String) {
    if let Err(error) = profiles::engine_load(shared.profile, &shared, &engine_id).await {
        let _ = shared.events.send(AdapterEvent::Fault {
            model: Some(model.clone()),
            class: "engine_unreachable".to_owned(),
            detail: error.to_string(),
        });
        lock(&shared.overrides).remove(&model);
        return;
    }
    let deadline = tokio::time::Instant::now() + shared.spec.ready_timeout();
    let mut interval = tokio::time::interval(Duration::from_millis(500));
    loop {
        let outcome = tokio::select! {
            () = tokio::time::sleep_until(deadline) => LoadPoll::Failed("load_timeout", "model load timed out".to_owned()),
            _ = interval.tick() => poll_load_once(&shared, &engine_id).await,
        };
        match outcome {
            LoadPoll::Loaded => {
                let _ = shared.events.send(AdapterEvent::StatusChange {
                    model: model.clone(),
                    state: ModelState::Loaded,
                    detail: None,
                });
                lock(&shared.overrides).remove(&model);
                return;
            }
            LoadPoll::Pending(percent) => {
                let _ = shared.events.send(AdapterEvent::Progress {
                    model: model.clone(),
                    percent,
                    stage: None,
                });
            }
            LoadPoll::Failed(class, detail) => {
                let _ = shared.events.send(AdapterEvent::Fault {
                    model: Some(model.clone()),
                    class: class.to_owned(),
                    detail,
                });
                lock(&shared.overrides).remove(&model);
                return;
            }
        }
    }
}

async fn poll_load_once(shared: &Shared, model: &str) -> LoadPoll {
    match fetch_engine_models(shared).await {
        Err(error) => LoadPoll::Failed("engine_unreachable", error.to_string()),
        Ok(listing) => match listing.iter().find(|entry| entry.name == model).map(|entry| entry.state) {
            Some(ModelState::Loaded) => LoadPoll::Loaded,
            Some(_) => match query_engine_health(shared).await {
                EngineHealth::Loading(percent) => LoadPoll::Pending(percent),
                _ => LoadPoll::Pending(None),
            },
            None => LoadPoll::Failed("model_vanished", format!("engine no longer lists {model:?}")),
        },
    }
}

async fn unload_model(State(shared): State<Arc<Shared>>, Json(body): Json<ModelRequest>) -> Response {
    let model = body.model;
    if let Err(reason) = profiles::load_supported(shared.profile, &shared).await {
        return error_response(StatusCode::NOT_IMPLEMENTED, "pinned_engine", &reason);
    }
    let listing = match fetch_engine_models(&shared).await {
        Ok(listing) => listing,
        Err(error) => return error_response(StatusCode::SERVICE_UNAVAILABLE, "engine_unreachable", &error.to_string()),
    };
    let Some(entry) = listing.iter().find(|entry| config_name(&shared.spec, &entry.name) == model) else {
        return error_response(StatusCode::NOT_FOUND, "unknown_model", &format!("engine does not list {model:?}"));
    };
    let state = entry.state;
    let engine_id = entry.name.clone();
    if state != ModelState::Loaded {
        return error_response(StatusCode::CONFLICT, "not_loaded", "model is not loaded");
    }

    if let Err(error) = profiles::engine_unload(shared.profile, &shared, &engine_id).await {
        return error_response(StatusCode::BAD_GATEWAY, "unload_failed", &error.to_string());
    }

    let operation_id = shared.next_operation_id();
    tokio::spawn(run_unload_operation(shared.clone(), model.clone(), engine_id));
    (
        StatusCode::ACCEPTED,
        Json(OperationAccepted {
            operation_id,
            model,
            resolved: serde_json::Value::Null,
        }),
    )
        .into_response()
}

async fn run_unload_operation(shared: Arc<Shared>, model: String, engine_id: String) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut interval = tokio::time::interval(Duration::from_millis(500));
    loop {
        tokio::select! {
            () = tokio::time::sleep_until(deadline) => {
                let _ = shared.events.send(AdapterEvent::Fault {
                    model: Some(model.clone()),
                    class: "unload_timeout".to_owned(),
                    detail: "model did not unload in time".to_owned(),
                });
                return;
            }
            _ = interval.tick() => {
                let unloaded = match fetch_engine_models(&shared).await {
                    Ok(listing) => listing.iter().find(|entry| entry.name == engine_id).is_none_or(|entry| entry.state != ModelState::Loaded),
                    Err(_) => false,
                };
                if unloaded {
                    break;
                }
            }
        }
    }
    let _ = shared.events.send(AdapterEvent::StatusChange {
        model,
        state: ModelState::NotLoaded,
        detail: None,
    });
}

fn translate_model(shared: &Arc<Shared>, parsed: Option<&serde_json::Value>, body: Bytes) -> Bytes {
    let Some(value) = parsed else {
        return body;
    };
    let Some(model) = value.get("model").and_then(serde_json::Value::as_str) else {
        return body;
    };
    let Some(engine_id) = lock(&shared.alias_map).get(model).cloned() else {
        return body;
    };
    let mut translated = value.clone();
    translated["model"] = serde_json::json!(engine_id);
    serde_json::to_vec(&translated).map_or(body, Bytes::from)
}

fn resolved_config(shared: &Shared, model: &str) -> serde_json::Value {
    shared
        .spec
        .models
        .iter()
        .find(|entry| model_name(entry) == model)
        .map_or_else(|| serde_json::Value::Null, |entry| serde_json::json!(entry))
}

async fn passthrough(State(shared): State<Arc<Shared>>, uri: OriginalUri, body: Bytes) -> Response {
    let path = uri.path().to_owned();
    let request_id = shared.next_request_id();
    let (abort_tx, abort_rx) = watch::channel(false);
    shared.register_request(request_id.clone(), abort_tx);
    forward(&shared, &path, body, request_id, abort_rx).await
}

async fn forward(shared: &Arc<Shared>, path: &str, body: Bytes, request_id: String, abort_rx: watch::Receiver<bool>) -> Response {
    let parsed = serde_json::from_slice::<serde_json::Value>(&body).ok();
    let streaming = parsed
        .as_ref()
        .and_then(|value| value.get("stream").and_then(serde_json::Value::as_bool).filter(|streaming| *streaming))
        .is_some();
    let body = translate_model(shared, parsed.as_ref(), body);

    let start = Instant::now();
    let request = shared
        .engine_work_request(reqwest::Method::POST, path)
        .header(CONTENT_TYPE, "application/json")
        .body(body);
    let response = match request.send().await {
        Ok(response) => response,
        Err(error) => {
            shared.unregister_request(&request_id);
            return error_response(StatusCode::BAD_GATEWAY, "engine_unreachable", &error.to_string());
        }
    };
    if streaming && response.status().is_success() {
        return stream_passthrough(shared.clone(), response, request_id, abort_rx, start);
    }
    buffered_passthrough(shared.clone(), response, request_id, abort_rx, start).await
}

async fn buffered_passthrough(
    shared: Arc<Shared>,
    response: reqwest::Response,
    request_id: String,
    mut abort_rx: watch::Receiver<bool>,
    start: Instant,
) -> Response {
    let status = response.status();
    let bytes = tokio::select! {
        bytes = crate::shared::response_bytes(response) => bytes,
        _ = abort_rx.changed() => {
            shared.unregister_request(&request_id);
            return cancelled_response();
        }
    };
    let bytes = match bytes {
        Ok(bytes) => bytes,
        Err(error) => {
            shared.unregister_request(&request_id);
            return error_response(StatusCode::BAD_GATEWAY, "engine_stream", &error.to_string());
        }
    };
    if let Ok(value) = serde_json::from_slice::<serde_json::Value>(&bytes) {
        record_response(&shared, &value, start.elapsed());
    }
    shared.unregister_request(&request_id);
    let mut response = Response::new(axum::body::Body::from(bytes));
    *response.status_mut() = status;
    attach_request_id(&mut response, &request_id);
    response
}

#[derive(Default)]
struct StreamStats {
    native_recorded: bool,
    usage: Option<(u64, u64)>,
}

fn stream_passthrough(shared: Arc<Shared>, response: reqwest::Response, request_id: String, mut abort_rx: watch::Receiver<bool>, start: Instant) -> Response {
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Event, Infallible>>(4);
    let header_request_id = request_id.clone();
    tokio::spawn(async move {
        let mut stream = response.bytes_stream();
        let mut line_buffer: Vec<u8> = Vec::new();
        let mut stats = StreamStats::default();
        loop {
            let keep_going = tokio::select! {
                chunk = stream.next() => match chunk {
                    Some(Ok(bytes)) => {
                        let mut alive = true;
                        for part in bytes.split_inclusive(|byte| *byte == b'\n') {
                            if part.len() > MAX_SSE_LINE_BYTES.saturating_sub(line_buffer.len()) {
                                let _ = tx.send(Ok(Event::default().event("error").data("engine stream line exceeds limit"))).await;
                                alive = false;
                                break;
                            }
                            line_buffer.extend_from_slice(part);
                            if part.ends_with(b"\n") {
                                if !handle_sse_line(&shared, &tx, &line_buffer, &mut stats).await {
                                    alive = false;
                                    break;
                                }
                                line_buffer.clear();
                            }
                        }
                        alive
                    }
                    Some(Err(error)) => {
                        tracing::warn!(%error, "engine stream error");
                        false
                    }
                    None => false,
                },
                _ = abort_rx.changed() => {
                    false
                }
            };
            if !keep_going {
                break;
            }
        }
        if !stats.native_recorded
            && let Some((prompt, completion)) = stats.usage
        {
            record_wall_clock(&shared, prompt, completion, start.elapsed());
        }
        shared.unregister_request(&request_id);
    });
    let mut response = Sse::new(ReceiverStream::new(rx)).keep_alive(KeepAlive::default()).into_response();
    attach_request_id(&mut response, &header_request_id);
    response
}

async fn handle_sse_line(shared: &Arc<Shared>, tx: &tokio::sync::mpsc::Sender<Result<Event, Infallible>>, line: &[u8], stats: &mut StreamStats) -> bool {
    let Ok(text) = std::str::from_utf8(line) else {
        return true;
    };
    let text = text.trim_end_matches(['\r', '\n']);
    let Some(payload) = text.strip_prefix("data:") else {
        return true;
    };
    let payload = payload.trim_start();
    if payload == "[DONE]" {
        return true;
    }
    if let Ok(value) = serde_json::from_str::<serde_json::Value>(payload) {
        let now = crate::contract::now_ms();
        if let Some(timing) = profiles::extract_timing(shared.profile, &value, now) {
            shared.stats.record(timing);
            stats.native_recorded = true;
        }
        if let Some(usage) = value.get("usage")
            && let Some(completion) = usage.get("completion_tokens").and_then(serde_json::Value::as_u64)
        {
            let prompt = usage.get("prompt_tokens").and_then(serde_json::Value::as_u64).unwrap_or(0);
            stats.usage = Some((prompt, completion));
        }
    }
    tx.send(Ok(Event::default().data(payload))).await.is_ok()
}

fn attach_request_id(response: &mut Response, request_id: &str) {
    if let Ok(value) = HeaderValue::from_str(request_id) {
        response.headers_mut().insert(REQUEST_ID_HEADER, value);
    }
}

fn cancelled_response() -> Response {
    let status = StatusCode::from_u16(499).unwrap_or(StatusCode::BAD_REQUEST);
    (status, Json(serde_json::json!({ "error": "aborted" }))).into_response()
}

fn error_response(status: StatusCode, reason: &str, detail: &str) -> Response {
    (status, Json(serde_json::json!({ "error": reason, "detail": detail }))).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn oversized_stream_line_emits_error_and_closes() -> anyhow::Result<()> {
        use tokio::io::AsyncReadExt;
        use tokio::io::AsyncWriteExt;
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0)).await?;
        let address = listener.local_addr()?;
        let producer = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await?;
            let mut request = Vec::new();
            while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                if socket.read_buf(&mut request).await? == 0 {
                    return Err(std::io::ErrorKind::UnexpectedEof.into());
                }
            }
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\ndata: ")
                .await?;
            let chunk = [b'x'; 8192];
            for _ in 0..=(MAX_SSE_LINE_BYTES / chunk.len()) {
                if socket.write_all(&chunk).await.is_err() {
                    break;
                }
            }
            Ok::<(), std::io::Error>(())
        });
        let engine_response = reqwest::Client::new().get(format!("http://{address}/")).send().await?;
        let spec = crate::contract::EngineSpec {
            contract: crate::contract::CONTRACT_VERSION,
            profile: "generic".to_owned(),
            mode: crate::contract::EngineMode::Attach,
            engine: "test".to_owned(),
            executable: None,
            args: Vec::new(),
            models: Vec::new(),
            address: None,
            api_key: None,
            ready_timeout_secs: None,
        };
        let shared = Arc::new(Shared::new(
            crate::contract::EngineProfile::Generic,
            spec,
            "token".to_owned(),
            format!("http://{address}"),
        )?);
        let (_abort, receiver) = watch::channel(false);
        let response = stream_passthrough(shared, engine_response, "test".to_owned(), receiver, Instant::now());
        let bytes = axum::body::to_bytes(response.into_body(), MAX_SSE_LINE_BYTES).await?;
        let text = std::str::from_utf8(&bytes)?;
        anyhow::ensure!(text.contains("event: error"), "stream did not report an error");
        anyhow::ensure!(text.contains("engine stream line exceeds limit"), "stream did not report the size limit");
        producer.await??;
        Ok(())
    }
}
