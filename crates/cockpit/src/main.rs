use serde::Serialize;
use tauri::Emitter;
use tokio::sync::Mutex;
use tokio::sync::mpsc;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use aankh_core::identity::NodeKey;
use cockpit::key;
use cockpit::view;
use cockpit::wire;
use cockpit::wire::WireEvent;

#[derive(Default)]
struct Connection {
    task: Mutex<Option<JoinHandle<()>>>,
    shutdown: Mutex<Option<watch::Sender<bool>>>,
}

#[derive(Serialize)]
struct IdentityView {
    node_id: String,
    public_key: String,
}

fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    if let Err(error) = tauri::Builder::default()
        .manage(Connection::default())
        .invoke_handler(tauri::generate_handler![connect_hub, disconnect_hub, identity])
        .run(tauri::generate_context!())
    {
        tracing::error!(%error, "cockpit application error");
    }
}

#[tauri::command]
async fn connect_hub(app: tauri::AppHandle, state: tauri::State<'_, Connection>, url: String) -> Result<(), String> {
    stop_connection(&state).await;
    let path = key::key_path().map_err(|error| error.to_string())?;
    let node_key: NodeKey = key::load_or_generate(&path).map_err(|error| error.to_string())?;
    let (events_tx, events_rx) = mpsc::unbounded_channel::<WireEvent>();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let task = tokio::spawn(wire::run(url.clone(), node_key, events_tx, shutdown_rx));
    tokio::spawn(forward_events(app.clone(), url.clone(), events_rx));
    *state.shutdown.lock().await = Some(shutdown_tx);
    *state.task.lock().await = Some(task);
    Ok(())
}

#[tauri::command]
async fn disconnect_hub(app: tauri::AppHandle, state: tauri::State<'_, Connection>) -> Result<(), String> {
    stop_connection(&state).await;
    let _ = app.emit("cockpit://connection", &serde_json::json!({ "state": "disconnected" }));
    Ok(())
}

#[tauri::command]
async fn identity() -> Result<IdentityView, String> {
    let path = key::key_path().map_err(|error| error.to_string())?;
    let node_key = key::load_or_generate(&path).map_err(|error| error.to_string())?;
    Ok(IdentityView {
        node_id: node_key.node_id(),
        public_key: node_key.public_hex(),
    })
}

async fn stop_connection(state: &Connection) {
    if let Some(sender) = state.shutdown.lock().await.take() {
        let _ = sender.send(true);
    }
    if let Some(task) = state.task.lock().await.take() {
        task.abort();
    }
}

async fn forward_events(app: tauri::AppHandle, url: String, mut events: mpsc::UnboundedReceiver<WireEvent>) {
    while let Some(event) = events.recv().await {
        let name = event_name(&event);
        let payload = match event {
            WireEvent::Connected { epoch, nodes } => serde_json::json!({
                "state": "connected",
                "epoch": epoch,
                "nodes": nodes,
                "url": url,
            }),
            WireEvent::Snapshot(snapshot) => serde_json::to_value(view::snapshot_view(&snapshot)).unwrap_or_default(),
            WireEvent::Telemetry(batch) => serde_json::to_value(view::live_update(&batch)).unwrap_or_default(),
            WireEvent::NodeStatus(status) => serde_json::to_value(&status).unwrap_or_default(),
            WireEvent::Lost { reason } => serde_json::json!({
                "state": "reconnecting",
                "reason": reason,
                "url": url,
            }),
        };
        let _ = app.emit(name, &payload);
    }
}

fn event_name(event: &WireEvent) -> &'static str {
    match event {
        WireEvent::Connected { .. } | WireEvent::Lost { .. } => "cockpit://connection",
        WireEvent::Snapshot(_) => "cockpit://view",
        WireEvent::Telemetry(_) => "cockpit://live",
        WireEvent::NodeStatus(_) => "cockpit://node-status",
    }
}
