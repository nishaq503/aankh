use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::time::Duration;

use anyhow::Context;
use anyhow::Result;
use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::sync::Notify;
use tokio::sync::mpsc;
use tokio::sync::watch;
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tracing::debug;
use tracing::error;
use tracing::info;
use tracing::warn;

use crate::hub_state::DecisionResolution;
use crate::hub_state::HubState;
use crate::hub_state::RoleMappingEntry;
use crate::identity::NodeKey;
use crate::roster::RosterStore;
use crate::run::DecisionState;
use crate::run::ExchangeAuthor;
use crate::run::Resolution;
use crate::run::StepRecord;
use crate::run::validate_resolution;
use crate::wire::decode_hex_array;
use crate::wire::envelope_for;
use crate::wire::random_nonce_hex;
use crate::wire::recv_envelope;
use crate::wire::send_envelope;
use crate::wire::tls;
use crate::wire::verify_signature;
use crate::workflow::canonicalize;
use aankh_protocol::cockpit::CockpitNode;
use aankh_protocol::cockpit::CockpitNodeStatus;
use aankh_protocol::cockpit::CockpitSnapshot;
use aankh_protocol::cockpit::CockpitTelemetry;
use aankh_protocol::cockpit::DecisionSnapshot;
use aankh_protocol::cockpit::ExchangeSnapshot;
use aankh_protocol::cockpit::HitlReframe;
use aankh_protocol::cockpit::HitlReframed;
use aankh_protocol::cockpit::HitlRejected;
use aankh_protocol::cockpit::HitlResolve;
use aankh_protocol::cockpit::HitlResolved;
use aankh_protocol::cockpit::LabMapping;
use aankh_protocol::cockpit::LabMappingEntry;
use aankh_protocol::cockpit::LabMigration;
use aankh_protocol::cockpit::LabOutcome;
use aankh_protocol::cockpit::LabSnapshot;
use aankh_protocol::cockpit::LabUpdate;
use aankh_protocol::cockpit::LoopBudget;
use aankh_protocol::cockpit::MetricSeries;
use aankh_protocol::cockpit::RunSnapshot;
use aankh_protocol::cockpit::RunsSnapshot;
use aankh_protocol::cockpit::SeriesPoint;
use aankh_protocol::cockpit::StepSnapshot;
use aankh_protocol::cockpit::StorageState;
use aankh_protocol::derive_node_id;
use aankh_protocol::telemetry::SamplePayload;
use adapter::contract::now_ms;

use aankh_protocol::Ack;
use aankh_protocol::Admit;
use aankh_protocol::Challenge;
use aankh_protocol::Envelope;
use aankh_protocol::Hello;
use aankh_protocol::HubHandoff;
use aankh_protocol::Message;
use aankh_protocol::PROTOCOL_VERSION;
use aankh_protocol::RefusalCode;
use aankh_protocol::Refused;
use aankh_protocol::Role;
use aankh_protocol::RosterAck;
use aankh_protocol::RosterEntry;
use aankh_protocol::RosterOutcome;
use aankh_protocol::RosterUpdate;
use aankh_protocol::SeqState;
use aankh_protocol::StepResult;
use aankh_protocol::StoragePressure;
use aankh_protocol::WeightFetchResult;
use aankh_protocol::Welcome;
use aankh_protocol::WorkflowRejected;
use aankh_protocol::WorkflowStored;
use aankh_protocol::challenge_sign_bytes;
use aankh_protocol::hello_sign_bytes;
use aankh_protocol::version_major;

pub const INITIAL_EPOCH: u64 = 1;

const ROSTER_POLL: Duration = Duration::from_secs(1);
const HUB_FRAME_LIMIT: usize = 8 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct HubIdentity {
    pub node_id: String,
    pub epoch: u64,
    pub key: NodeKey,
}

enum Outgoing {
    Frame(Message),
    Shutdown(Message),
}

#[derive(Debug, Clone)]
pub enum HubEvent {
    StepResult(String, StepResult),
    NodeConnected(String),
    NodeDisconnected(String),
    WeightFetchResult(WeightFetchResult),
}

struct ConnHandle {
    conn_id: usize,
    node_id: String,
    viewer: bool,
    tx: mpsc::UnboundedSender<Outgoing>,
}

type Handles = Arc<Mutex<Vec<ConnHandle>>>;

fn lock(handles: &Handles) -> MutexGuard<'_, Vec<ConnHandle>> {
    handles.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn notify_viewers(handles: &Handles, node_id: &str, connected: bool) {
    let status = Message::CockpitNodeStatus(CockpitNodeStatus {
        node_id: node_id.to_owned(),
        connected,
    });
    for handle in lock(handles).iter() {
        if handle.viewer {
            let _ = handle.tx.send(Outgoing::Frame(status.clone()));
        }
    }
}

struct ConnContext {
    acceptor: TlsAcceptor,
    identity: HubIdentity,
    roster: Arc<RosterStore>,
    hub_state: Arc<HubState>,
    handles: Handles,
    changed: Arc<Notify>,
    event_tx: mpsc::UnboundedSender<HubEvent>,
    shutdown: watch::Receiver<bool>,
    pressure: Arc<Mutex<Option<(String, StoragePressure)>>>,
}

struct BroadcastState {
    version: u64,
    sent: Vec<RosterEntry>,
}

struct RosterBroadcast {
    handles: Handles,
    changed: Arc<Notify>,
    state: BroadcastState,
}

pub async fn serve_with_listener(
    listener: TcpListener,
    roster: Arc<RosterStore>,
    identity: HubIdentity,
    hub_state: Arc<HubState>,
    dispatch_rx: mpsc::UnboundedReceiver<(String, Message)>,
    event_tx: mpsc::UnboundedSender<HubEvent>,
    shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let broadcast = RosterBroadcast {
        handles: Arc::new(Mutex::new(Vec::new())),
        changed: Arc::new(Notify::new()),
        state: BroadcastState {
            version: roster.version().context("read initial roster version")?,
            sent: roster.entries().context("read initial roster")?,
        },
    };
    let wire = HubWire {
        acceptor: tls::acceptor(&identity.key)?,
        roster: Arc::clone(&roster),
        broadcast,
        identity,
        hub_state: Arc::clone(&hub_state),
        dispatch_rx,
        event_tx,
        shutdown,
        pressure: Arc::new(Mutex::new(None)),
    };
    serve_loop(listener, wire).await;
    Ok(())
}

struct HubWire {
    acceptor: TlsAcceptor,
    roster: Arc<RosterStore>,
    broadcast: RosterBroadcast,
    identity: HubIdentity,
    hub_state: Arc<HubState>,
    dispatch_rx: mpsc::UnboundedReceiver<(String, Message)>,
    event_tx: mpsc::UnboundedSender<HubEvent>,
    shutdown: watch::Receiver<bool>,
    pressure: Arc<Mutex<Option<(String, StoragePressure)>>>,
}

async fn serve_loop(listener: TcpListener, wire: HubWire) {
    let HubWire {
        acceptor,
        roster,
        broadcast,
        identity,
        hub_state,
        mut dispatch_rx,
        event_tx,
        mut shutdown,
        pressure,
    } = wire;
    let RosterBroadcast { handles, changed, mut state } = broadcast;
    let mut tick = tokio::time::interval(ROSTER_POLL);
    let mut runs_last: Option<RunsSnapshot> = None;
    let mut next_conn_id = 0usize;
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, peer)) => {
                        next_conn_id += 1;
                        let (tx, rx) = mpsc::unbounded_channel();
                        let ctx = ConnContext {
                            acceptor: acceptor.clone(),
                            identity: identity.clone(),
                            roster: Arc::clone(&roster),
                            hub_state: Arc::clone(&hub_state),
                            handles: Arc::clone(&handles),
                            changed: Arc::clone(&changed),
                            event_tx: event_tx.clone(),
                            shutdown: shutdown.clone(),
                            pressure: Arc::clone(&pressure),
                        };
                        tokio::spawn(handle_connection(stream, peer, ctx, next_conn_id, tx, rx));
                    }
                    Err(err) => error!(%err, "hub wire accept failed"),
                }
            }
            dispatched = dispatch_rx.recv() => {
                if let Some((node_id, message)) = dispatched {
                    let target = lock(&handles)
                        .iter()
                        .find(|handle| handle.node_id == node_id && !handle.viewer)
                        .map(|handle| handle.tx.clone());
                    if let Some(tx) = target {
                        if tx.send(Outgoing::Frame(message)).is_err() {
                            warn!(node_id = %node_id, "dispatch target connection gone");
                        }
                    } else {
                        warn!(node_id = %node_id, "dispatch target not connected");
                    }
                } else {
                    error!("engine dispatch channel closed; stopping the hub wire server");
                    break;
                }
            }
            _ = tick.tick() => {
                broadcast_if_changed(&roster, &handles, &mut state);
                broadcast_runs_if_changed(&hub_state, &handles, &mut runs_last);
            }
            () = changed.notified() => broadcast_if_changed(&roster, &handles, &mut state),
            _ = shutdown.changed() => {
                info!("hub demoted; stopping the hub wire server");
                break;
            }
        }
    }
}

async fn handle_connection(
    stream: TcpStream,
    peer: SocketAddr,
    ctx: ConnContext,
    conn_id: usize,
    tx: mpsc::UnboundedSender<Outgoing>,
    rx: mpsc::UnboundedReceiver<Outgoing>,
) {
    if let Err(err) = session(stream, peer, ctx, conn_id, tx, rx).await {
        warn!(%err, %peer, "hub wire connection ended");
    }
}

struct Authenticated {
    ws: tls::ServerStream,
    seq: SeqState,
    hello: Hello,
}

fn hub_ws_config() -> WebSocketConfig {
    WebSocketConfig::default().max_frame_size(Some(HUB_FRAME_LIMIT))
}

async fn handshake(stream: TcpStream, ctx: &ConnContext) -> Result<Option<Authenticated>> {
    let mut ws = tls::accept(&ctx.acceptor, stream, Some(hub_ws_config())).await?;
    let mut seq = SeqState::default();
    let Some(hello_envelope) = recv_envelope(&mut ws).await.context("read hello")? else {
        refuse_frame(&mut ws, &ctx.identity, &mut seq, RefusalCode::ProtocolViolation).await;
        return Ok(None);
    };
    if !seq.observe(hello_envelope.seq) {
        refuse_frame(&mut ws, &ctx.identity, &mut seq, RefusalCode::ProtocolViolation).await;
        return Ok(None);
    }
    let Message::Hello(hello) = hello_envelope.payload else {
        refuse_frame(&mut ws, &ctx.identity, &mut seq, RefusalCode::ProtocolViolation).await;
        return Ok(None);
    };
    let entries = ctx.roster.entries().context("read roster")?;
    if let Err(code) = authenticate_hello(&hello, &entries) {
        refuse_frame(&mut ws, &ctx.identity, &mut seq, code).await;
        return Ok(None);
    }
    let nonce = random_nonce_hex();
    let challenge = Message::Challenge(Challenge { nonce: nonce.clone() });
    send_envelope(&mut ws, &envelope_for(ctx.identity.epoch, &ctx.identity.node_id, &mut seq, challenge)).await?;
    let Some(auth_envelope) = recv_envelope(&mut ws).await.context("read auth")? else {
        refuse_frame(&mut ws, &ctx.identity, &mut seq, RefusalCode::ProtocolViolation).await;
        return Ok(None);
    };
    if !seq.observe(auth_envelope.seq) {
        refuse_frame(&mut ws, &ctx.identity, &mut seq, RefusalCode::ProtocolViolation).await;
        return Ok(None);
    }
    let Message::Auth(auth) = auth_envelope.payload else {
        refuse_frame(&mut ws, &ctx.identity, &mut seq, RefusalCode::ProtocolViolation).await;
        return Ok(None);
    };
    let challenge_bytes = challenge_sign_bytes(&hello.node_id, &nonce);
    match verify_signature(&hello.public_key, &challenge_bytes, &auth.signature) {
        Ok(true) => Ok(Some(Authenticated { ws, seq, hello })),
        Ok(false) => {
            refuse_frame(&mut ws, &ctx.identity, &mut seq, RefusalCode::AuthFailed).await;
            Ok(None)
        }
        Err(code) => {
            refuse_frame(&mut ws, &ctx.identity, &mut seq, code).await;
            Ok(None)
        }
    }
}

async fn session(
    stream: TcpStream,
    peer: SocketAddr,
    ctx: ConnContext,
    conn_id: usize,
    tx: mpsc::UnboundedSender<Outgoing>,
    rx: mpsc::UnboundedReceiver<Outgoing>,
) -> Result<()> {
    let authenticated = tokio::time::timeout(tls::HANDSHAKE_TIMEOUT, handshake(stream, &ctx))
        .await
        .context("handshake timed out")??;
    let Some(Authenticated { mut ws, mut seq, hello }) = authenticated else {
        return Ok(());
    };
    let node_id = hello.node_id.clone();
    let viewer = hello.viewer;
    lock(&ctx.handles).push(ConnHandle {
        conn_id,
        node_id: node_id.clone(),
        viewer,
        tx,
    });
    let entries = ctx.roster.entries().context("read roster")?;
    let refusal = match authenticate_hello(&hello, &entries) {
        Err(code) => Some(code),
        Ok(()) if viewer && !entries.iter().any(|entry| entry.node_id == node_id && entry.role == Role::Operator) => Some(RefusalCode::NotAuthorized),
        Ok(()) => None,
    };
    if let Some(code) = refusal {
        lock(&ctx.handles).retain(|handle| handle.conn_id != conn_id);
        refuse_frame(&mut ws, &ctx.identity, &mut seq, code).await;
        return Ok(());
    }
    if let Err(error) = send_envelope(
        &mut ws,
        &envelope_for(
            ctx.identity.epoch,
            &ctx.identity.node_id,
            &mut seq,
            Message::Welcome(Welcome { roster: entries }),
        ),
    )
    .await
    {
        lock(&ctx.handles).retain(|handle| handle.conn_id != conn_id);
        return Err(error);
    }
    info!(node_id = %node_id, %peer, name = ?hello.name, viewer, "node connected");
    if !viewer {
        notify_viewers(&ctx.handles, &node_id, true);
        let _ = ctx.event_tx.send(HubEvent::NodeConnected(node_id.clone()));
    }
    let channel = Channel {
        ws,
        peer,
        ctx,
        conn_id,
        node_id,
        viewer,
        seq,
        rx,
    };
    channel.run().await;
    Ok(())
}

struct Channel<S> {
    ws: WebSocketStream<S>,
    peer: SocketAddr,
    ctx: ConnContext,
    conn_id: usize,
    node_id: String,
    viewer: bool,
    seq: SeqState,
    rx: mpsc::UnboundedReceiver<Outgoing>,
}

impl<S: AsyncRead + AsyncWrite + Unpin> Channel<S> {
    async fn run(self) {
        let Channel {
            mut ws,
            peer,
            ctx,
            conn_id,
            node_id,
            viewer,
            mut seq,
            rx: mut inbox,
        } = self;
        let mut shutdown = ctx.shutdown.clone();
        loop {
            if *shutdown.borrow() {
                break;
            }
            tokio::select! {
                incoming = recv_envelope(&mut ws) => {
                    match incoming {
                        Ok(Some(frame)) => {
                            if !handle_frame(&mut ws, &ctx, &mut seq, viewer, &node_id, peer, frame).await {
                                break;
                            }
                        }
                        Ok(None) => break,
                        Err(err) => {
                            debug!(%err, %peer, "hub wire frame error");
                            break;
                        }
                    }
                }
                outgoing = inbox.recv() => {
                    match outgoing {
                        Some(Outgoing::Frame(message)) => {
                            let envelope = envelope_for(ctx.identity.epoch, &ctx.identity.node_id, &mut seq, message);
                            if send_envelope(&mut ws, &envelope).await.is_err() {
                                break;
                            }
                        }
                        Some(Outgoing::Shutdown(message)) => {
                            let envelope = envelope_for(ctx.identity.epoch, &ctx.identity.node_id, &mut seq, message);
                            let _ = send_envelope(&mut ws, &envelope).await;
                            break;
                        }
                        None => break,
                    }
                }
                _ = shutdown.changed() => break,
            }
        }
        lock(&ctx.handles).retain(|handle| handle.conn_id != conn_id);
        let still_connected = lock(&ctx.handles).iter().any(|handle| handle.node_id == node_id && !handle.viewer);
        if !still_connected && !viewer {
            notify_viewers(&ctx.handles, &node_id, false);
            let _ = ctx.event_tx.send(HubEvent::NodeDisconnected(node_id));
        }
    }
}

async fn handle_frame<S>(
    ws: &mut WebSocketStream<S>,
    ctx: &ConnContext,
    seq: &mut SeqState,
    viewer: bool,
    node_id: &str,
    peer: SocketAddr,
    frame: Envelope,
) -> bool
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if !seq.observe(frame.seq) {
        return true;
    }
    let admin = node_id == ctx.identity.node_id;
    let operator = match ctx.roster.role(node_id) {
        Ok(Some(role)) => role == Role::Operator,
        Ok(None) => {
            refuse_frame(ws, &ctx.identity, seq, RefusalCode::Revoked).await;
            return false;
        }
        Err(error) => {
            error!(%error, "roster role read failed");
            return false;
        }
    };

    match frame.payload {
        Message::Admit(admit) if operator => {
            match admit_entry(&admit, &ctx.identity.node_id, &ctx.roster) {
                Ok(entry) => {
                    if let Err(error) = ctx.hub_state.record_admission(&entry) {
                        error!(%error, node_id = %entry.node_id, "registry admission mirror failed");
                    }
                    ctx.changed.notify_waiters();
                    info!(node_id = %entry.node_id, name = ?entry.name, "roster admission");
                    let admitted = entry.node_id.clone();
                    send_roster_ack(ws, &ctx.identity, seq, RosterOutcome::Admitted(admitted)).await;
                }
                Err(code) => {
                    if admin {
                        refuse_frame(ws, &ctx.identity, seq, code).await;
                        return false;
                    }
                    warn!(%code, "viewer admission refused");
                    send_roster_ack(ws, &ctx.identity, seq, RosterOutcome::Refused(code)).await;
                }
            }
            true
        }
        Message::Revoke(revoke) if operator => {
            match ctx.roster.revoke(&revoke.node_id) {
                Ok(true) => {
                    if let Err(error) = ctx.hub_state.record_revocation(&revoke.node_id) {
                        error!(%error, node_id = %revoke.node_id, "registry revocation mirror failed");
                    }
                    ctx.changed.notify_waiters();
                    info!(node_id = %revoke.node_id, "roster revocation");
                    let revoked = revoke.node_id.clone();
                    send_roster_ack(ws, &ctx.identity, seq, RosterOutcome::Revoked(revoked)).await;
                }
                Ok(false) => {
                    if admin {
                        refuse_frame(ws, &ctx.identity, seq, RefusalCode::UnknownNode).await;
                        return false;
                    }
                    send_roster_ack(ws, &ctx.identity, seq, RosterOutcome::Refused(RefusalCode::UnknownNode)).await;
                }
                Err(err) => {
                    error!(%err, "roster revoke failed");
                    if admin {
                        refuse_frame(ws, &ctx.identity, seq, RefusalCode::BadAdmission).await;
                        return false;
                    }
                    send_roster_ack(ws, &ctx.identity, seq, RosterOutcome::Refused(RefusalCode::BadAdmission)).await;
                }
            }
            true
        }
        Message::CockpitRequest if operator => {
            match cockpit_snapshot(ctx) {
                Ok(snapshot) => {
                    let envelope = envelope_for(ctx.identity.epoch, &ctx.identity.node_id, seq, Message::CockpitSnapshot(snapshot));
                    if send_envelope(ws, &envelope).await.is_err() {
                        return false;
                    }
                }
                Err(error) => {
                    error!(%error, "cockpit snapshot build failed");
                }
            }
            true
        }
        Message::WorkflowSubmit(submit) if operator => {
            match store_workflow_definition(&submit.name, &submit.definition, &ctx.hub_state) {
                Ok(()) => {
                    let name = submit.name.trim().to_owned();
                    info!(name = %name, "workflow definition stored");
                    let envelope = envelope_for(ctx.identity.epoch, &ctx.identity.node_id, seq, Message::WorkflowStored(WorkflowStored { name }));
                    if send_envelope(ws, &envelope).await.is_err() {
                        return false;
                    }
                }
                Err(reason) => {
                    warn!(name = %submit.name, %reason, "workflow definition rejected");
                    let envelope = envelope_for(
                        ctx.identity.epoch,
                        &ctx.identity.node_id,
                        seq,
                        Message::WorkflowRejected(WorkflowRejected {
                            name: submit.name.trim().to_owned(),
                            reason,
                        }),
                    );
                    if send_envelope(ws, &envelope).await.is_err() {
                        return false;
                    }
                }
            }
            true
        }
        Message::RunsRequest if operator => {
            match runs_snapshot(&ctx.hub_state) {
                Ok(snapshot) => {
                    let envelope = envelope_for(ctx.identity.epoch, &ctx.identity.node_id, seq, Message::RunsSnapshot(snapshot));
                    if send_envelope(ws, &envelope).await.is_err() {
                        return false;
                    }
                }
                Err(error) => {
                    error!(%error, "runs snapshot build failed");
                }
            }
            true
        }
        Message::HitlResolve(resolve) if operator => {
            let outcome = match apply_hitl_resolve(&resolve, &ctx.hub_state) {
                Ok(decision_id) => Message::HitlResolved(HitlResolved { decision_id }),
                Err((decision_id, reason)) => {
                    warn!(decision_id = %decision_id, %reason, "hitl resolve rejected");
                    Message::HitlRejected(HitlRejected { decision_id, reason })
                }
            };
            let envelope = envelope_for(ctx.identity.epoch, &ctx.identity.node_id, seq, outcome);
            send_envelope(ws, &envelope).await.is_ok()
        }
        Message::HitlReframe(reframe) if operator => {
            let outcome = match apply_hitl_reframe(&reframe, &ctx.hub_state) {
                Ok(decision_id) => Message::HitlReframed(HitlReframed { decision_id }),
                Err((decision_id, reason)) => {
                    warn!(decision_id = %decision_id, %reason, "hitl reframe rejected");
                    Message::HitlRejected(HitlRejected { decision_id, reason })
                }
            };
            let envelope = envelope_for(ctx.identity.epoch, &ctx.identity.node_id, seq, outcome);
            send_envelope(ws, &envelope).await.is_ok()
        }
        Message::LabRequest if operator => {
            match ctx.hub_state.lab_snapshot() {
                Ok(lab) => {
                    let snapshot = LabSnapshot {
                        tiers: lab.tiers.into_iter().collect(),
                        mappings: lab
                            .mappings
                            .into_iter()
                            .map(|(role, entries)| LabMapping {
                                role,
                                entries: entries
                                    .into_iter()
                                    .map(|entry| LabMappingEntry {
                                        model: entry.model,
                                        footprint_bytes: entry.footprint_bytes,
                                        source: entry.source,
                                    })
                                    .collect(),
                            })
                            .collect(),
                        migrations: lab.migrations.into_iter().map(|(from, to)| LabMigration { from, to }).collect(),
                    };
                    let envelope = envelope_for(ctx.identity.epoch, &ctx.identity.node_id, seq, Message::LabSnapshot(snapshot));
                    if send_envelope(ws, &envelope).await.is_err() {
                        return false;
                    }
                }
                Err(error) => {
                    error!(%error, "lab snapshot build failed");
                }
            }
            true
        }
        Message::LabUpdate(update) if operator => {
            let outcome = match apply_lab_update(&update, &ctx.hub_state) {
                Ok(()) => {
                    info!("lab config updated over the wire");
                    LabOutcome { applied: true, reason: None }
                }
                Err(reason) => {
                    warn!(%reason, "lab update rejected");
                    LabOutcome {
                        applied: false,
                        reason: Some(reason),
                    }
                }
            };
            let envelope = envelope_for(ctx.identity.epoch, &ctx.identity.node_id, seq, Message::LabOutcome(outcome));
            send_envelope(ws, &envelope).await.is_ok()
        }
        Message::StoragePressure(pressure) if !viewer => {
            *ctx.pressure.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = Some((node_id.to_owned(), pressure));
            true
        }
        Message::TelemetryBatch(batch) if !viewer => {
            let mut parsed: Vec<(u64, SamplePayload)> = Vec::with_capacity(batch.samples.len());
            for sample in &batch.samples {
                match serde_json::from_str::<SamplePayload>(&sample.payload) {
                    Ok(payload) => parsed.push((sample.seq, payload)),
                    Err(error) => {
                        warn!(%error, seq = sample.seq, "telemetry sample payload unparseable; skipped");
                    }
                }
            }
            match ctx.hub_state.record_telemetry_batch(node_id, &parsed) {
                Ok(up_to) => {
                    let envelope = envelope_for(
                        ctx.identity.epoch,
                        &ctx.identity.node_id,
                        seq,
                        Message::Ack(Ack {
                            up_to,
                            kind: "telemetry".to_owned(),
                        }),
                    );
                    if send_envelope(ws, &envelope).await.is_err() {
                        return false;
                    }
                }
                Err(error) => {
                    error!(%error, "telemetry batch persist failed");
                }
            }

            let viewers: Vec<mpsc::UnboundedSender<Outgoing>> = lock(&ctx.handles)
                .iter()
                .filter(|handle| handle.viewer)
                .map(|handle| handle.tx.clone())
                .collect();
            if !viewers.is_empty() {
                let samples: Vec<SamplePayload> = parsed.into_iter().map(|(_, payload)| payload).collect();
                for tx in viewers {
                    let message = CockpitTelemetry {
                        node_id: node_id.to_owned(),
                        samples: samples.clone(),
                    };
                    let _ = tx.send(Outgoing::Frame(Message::CockpitTelemetry(message)));
                }
            }
            true
        }
        Message::StepResult(result) if !viewer => {
            if ctx.event_tx.send(HubEvent::StepResult(node_id.to_owned(), result.clone())).is_err() {
                warn!(run_id = %result.run_id, step_id = %result.step_id, "engine event channel closed; step result dropped");
            }
            let envelope = envelope_for(
                ctx.identity.epoch,
                &ctx.identity.node_id,
                seq,
                Message::Ack(Ack {
                    up_to: result.outbox_id,
                    kind: "step".to_owned(),
                }),
            );
            send_envelope(ws, &envelope).await.is_ok()
        }
        Message::WeightFetchResult(result) if !viewer => {
            if ctx.event_tx.send(HubEvent::WeightFetchResult(result.clone())).is_err() {
                warn!(model = %result.model, "engine event channel closed; weight fetch result dropped");
            }
            true
        }
        Message::HubHandoffRequest if operator => match ctx.hub_state.snapshot() {
            Ok(snapshot) => match serde_json::to_string(&snapshot) {
                Ok(snapshot_json) => {
                    let handoff = Message::HubHandoff(HubHandoff {
                        epoch: ctx.identity.epoch,
                        snapshot_json,
                    });
                    let envelope = envelope_for(ctx.identity.epoch, &ctx.identity.node_id, seq, handoff);
                    info!(node_id, "hub state handoff served");
                    send_envelope(ws, &envelope).await.is_ok()
                }
                Err(error) => {
                    error!(%error, "hub snapshot not serializable");
                    refuse_frame(ws, &ctx.identity, seq, RefusalCode::Malformed).await;
                    false
                }
            },
            Err(error) => {
                error!(%error, "hub snapshot failed");
                refuse_frame(ws, &ctx.identity, seq, RefusalCode::ProtocolViolation).await;
                false
            }
        },
        Message::Admit(_)
        | Message::Revoke(_)
        | Message::CockpitRequest
        | Message::WorkflowSubmit(_)
        | Message::RunsRequest
        | Message::HitlResolve(_)
        | Message::HitlReframe(_)
        | Message::LabRequest
        | Message::LabUpdate(_)
        | Message::TelemetryBatch(_)
        | Message::StepResult(_)
        | Message::WeightFetchResult(_)
        | Message::HubHandoffRequest => {
            refuse_frame(ws, &ctx.identity, seq, RefusalCode::NotAuthorized).await;
            false
        }
        other => {
            debug!(?other, %peer, "ignoring node frame");
            true
        }
    }
}

fn store_workflow_definition(name: &str, definition: &str, state: &HubState) -> Result<(), String> {
    let name = name.trim();
    if name.is_empty() {
        return Err("workflow name is empty".to_owned());
    }
    let canonical = canonicalize(definition)?;
    state.save_workflow_def(name, &canonical).map_err(|error| error.to_string())
}

fn apply_lab_update(update: &LabUpdate, state: &HubState) -> std::result::Result<(), String> {
    let current_tiers = state.tiers().map_err(|error| error.to_string())?;
    for tier in &current_tiers {
        if !update.tiers.iter().any(|candidate| candidate == tier) {
            state.remove_tier(tier).map_err(|error| error.to_string())?;
        }
    }
    for tier in &update.tiers {
        state.add_tier(tier).map_err(|error| error.to_string())?;
    }
    let current_mappings = state.all_role_mappings().map_err(|error| error.to_string())?;
    for (role, _) in &current_mappings {
        if !update.mappings.iter().any(|mapping| &mapping.role == role) {
            state.set_role_mapping(role, &[]).map_err(|error| error.to_string())?;
        }
    }
    for mapping in &update.mappings {
        let entries: Vec<RoleMappingEntry> = mapping
            .entries
            .iter()
            .map(|entry| RoleMappingEntry {
                model: entry.model.clone(),
                footprint_bytes: entry.footprint_bytes,
                source: entry.source.clone(),
            })
            .collect();
        state.set_role_mapping(&mapping.role, &entries).map_err(|error| error.to_string())?;
    }
    let current_migrations = state.role_migrations().map_err(|error| error.to_string())?;
    for (from, _) in &current_migrations {
        if !update.migrations.iter().any(|migration| &migration.from == from) {
            state.remove_role_migration(from).map_err(|error| error.to_string())?;
        }
    }
    for migration in &update.migrations {
        state.add_role_migration(&migration.from, &migration.to).map_err(|error| error.to_string())?;
    }
    Ok(())
}

async fn send_roster_ack<S>(ws: &mut WebSocketStream<S>, identity: &HubIdentity, seq: &mut SeqState, outcome: RosterOutcome)
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let envelope = envelope_for(identity.epoch, &identity.node_id, seq, Message::RosterAck(RosterAck { outcome }));
    let _ = send_envelope(ws, &envelope).await;
}

const RUNS_SNAPSHOT_LIMIT: usize = 50;

fn runs_snapshot(state: &HubState) -> Result<RunsSnapshot> {
    let runs = state
        .recent_runs(RUNS_SNAPSHOT_LIMIT)?
        .into_iter()
        .map(|loaded| RunSnapshot {
            run_id: loaded.record.run_id,
            state: loaded.record.state.as_str().to_owned(),
            created_ms: loaded.record.created_ms,
            updated_ms: loaded.record.updated_ms,
            definition: loaded.record.definition,
            steps: loaded.steps.into_iter().map(step_snapshot).collect(),
            budgets: loaded
                .budgets
                .into_iter()
                .map(|(edge_index, remaining)| LoopBudget { edge_index, remaining })
                .collect(),
        })
        .collect();
    let mut decisions = Vec::new();
    for decision in state.all_open_decisions()? {
        let exchanges = state.exchanges(&decision.decision_id)?;
        decisions.push(DecisionSnapshot {
            decision_id: decision.decision_id,
            run_id: decision.run_id,
            step_id: decision.step_id,
            kind: decision.kind.as_str().to_owned(),
            state: decision.state.as_str().to_owned(),
            prompt: decision.prompt,
            created_ms: decision.created_ms,
            exchanges: exchanges
                .into_iter()
                .map(|turn| ExchangeSnapshot {
                    seq: turn.seq,
                    author: turn.author.as_str().to_owned(),
                    text: turn.text,
                    created_ms: turn.created_ms,
                })
                .collect(),
        });
    }
    Ok(RunsSnapshot { runs, decisions })
}

fn step_snapshot(record: StepRecord) -> StepSnapshot {
    StepSnapshot {
        step_id: record.step_id,
        origin: record.origin.as_str().to_owned(),
        pool_id: record.pool_id,
        state: record.state.as_str().to_owned(),
        attempts: record.attempts,
        iterations: record.iterations,
        node_id: record.node_id,
        port: record.port,
        output: record.output,
        injected: record.injected,
        queued_reason: record.queued_reason,
    }
}

fn apply_hitl_resolve(resolve: &HitlResolve, state: &HubState) -> std::result::Result<String, (String, String)> {
    let decision_id = resolve.decision_id.clone();
    let decision = match state.decision(&decision_id) {
        Ok(Some(decision)) => decision,
        Ok(None) => return Err((decision_id, "no such decision".to_owned())),
        Err(error) => return Err((decision_id, error.to_string())),
    };
    if decision.state != DecisionState::Open {
        return Err((decision_id, "decision is not open".to_owned()));
    }
    let Some(resolution) = Resolution::parse(&resolve.choice) else {
        return Err((decision_id, format!("unknown choice {}", resolve.choice)));
    };
    let edit_definition = match &resolve.definition {
        Some(definition) => match canonicalize(definition) {
            Ok(canonical) => Some(canonical),
            Err(reason) => return Err((decision_id, reason)),
        },
        None => None,
    };
    if let Err(reason) = validate_resolution(
        decision.kind,
        resolution,
        resolve.note.as_deref(),
        resolve.model.as_deref(),
        resolve.role.as_deref(),
        edit_definition.as_deref(),
    ) {
        return Err((decision_id, reason));
    }
    let applied = match state.resolve_decision(
        &decision_id,
        &DecisionResolution {
            resolution,
            note: resolve.note.clone(),
            model: resolve.model.clone(),
            role: resolve.role.clone(),
            edit_definition,
        },
    ) {
        Ok(applied) => applied,
        Err(error) => return Err((decision_id, error.to_string())),
    };
    if !applied {
        return Err((decision_id, "decision is not open".to_owned()));
    }
    info!(decision_id = %decision_id, choice = %resolve.choice, "hitl decision resolved over the wire");
    Ok(decision_id)
}

fn apply_hitl_reframe(reframe: &HitlReframe, state: &HubState) -> std::result::Result<String, (String, String)> {
    let decision_id = reframe.decision_id.clone();
    let note = reframe.note.trim();
    if note.is_empty() {
        return Err((decision_id, "reframe note is empty".to_owned()));
    }
    let decision = match state.decision(&decision_id) {
        Ok(Some(decision)) => decision,
        Ok(None) => return Err((decision_id, "no such decision".to_owned())),
        Err(error) => return Err((decision_id, error.to_string())),
    };
    if decision.state != DecisionState::Open {
        return Err((decision_id, "decision is not open".to_owned()));
    }
    if let Err(error) = state.add_exchange(&decision_id, ExchangeAuthor::Operator, note) {
        return Err((decision_id, error.to_string()));
    }
    info!(decision_id = %decision_id, "hitl decision reframed over the wire");
    Ok(decision_id)
}

fn broadcast_runs_if_changed(hub_state: &HubState, handles: &Handles, last: &mut Option<RunsSnapshot>) {
    let viewers: Vec<mpsc::UnboundedSender<Outgoing>> = lock(handles).iter().filter(|handle| handle.viewer).map(|handle| handle.tx.clone()).collect();
    if viewers.is_empty() {
        return;
    }
    let snapshot = match runs_snapshot(hub_state) {
        Ok(snapshot) => snapshot,
        Err(error) => {
            error!(%error, "runs snapshot build failed");
            return;
        }
    };
    if last.as_ref() == Some(&snapshot) {
        return;
    }
    *last = Some(snapshot.clone());
    for tx in viewers {
        let _ = tx.send(Outgoing::Frame(Message::RunsSnapshot(snapshot.clone())));
    }
}

const COCKPIT_WINDOW_MS: u64 = 60 * 60 * 1_000;

fn cockpit_snapshot(ctx: &ConnContext) -> Result<CockpitSnapshot> {
    let entries = ctx.roster.entries().context("read roster for cockpit snapshot")?;
    let connected: Vec<String> = lock(&ctx.handles).iter().map(|handle| handle.node_id.clone()).collect();
    let last: BTreeMap<String, SamplePayload> = ctx
        .hub_state
        .last_samples()?
        .into_iter()
        .map(|(node_id, taken_at_ms, os, engines)| (node_id, SamplePayload { taken_at_ms, os, engines }))
        .collect();
    let mut nodes = Vec::with_capacity(entries.len());
    for entry in entries {
        let latest = last.get(&entry.node_id).cloned();
        nodes.push(CockpitNode {
            connected: connected.contains(&entry.node_id),
            entry,
            latest,
        });
    }
    let since_ms = now_ms().saturating_sub(COCKPIT_WINDOW_MS);
    let mut series: Vec<MetricSeries> = Vec::new();
    for (node_id, scope, metric, bucket_ms, avg, max) in ctx.hub_state.telemetry_series(since_ms)? {
        match series.last_mut() {
            Some(last_series) if last_series.node_id == node_id && last_series.scope == scope && last_series.metric == metric => {
                last_series.points.push(SeriesPoint { bucket_ms, avg, max });
            }
            _ => series.push(MetricSeries {
                node_id,
                scope,
                metric,
                points: vec![SeriesPoint { bucket_ms, avg, max }],
            }),
        }
    }
    let high_water = ctx.hub_state.high_water_marks()?;
    let storage = ctx
        .pressure
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone()
        .map(|(node_id, pressure)| StorageState {
            node_id,
            free_bytes: pressure.free_bytes,
            threshold_bytes: pressure.threshold_bytes,
            under_pressure: pressure.under_pressure,
        });
    Ok(CockpitSnapshot {
        hub_node_id: ctx.identity.node_id.clone(),
        nodes,
        high_water,
        series,
        storage,
    })
}

fn authenticate_hello(hello: &Hello, roster: &[RosterEntry]) -> std::result::Result<(), RefusalCode> {
    if version_major(hello.protocol_version) != version_major(PROTOCOL_VERSION) {
        return Err(RefusalCode::VersionMismatch);
    }
    let key_bytes = decode_hex_array::<32>(&hello.public_key)?;
    if derive_node_id(&key_bytes) != hello.node_id {
        return Err(RefusalCode::KeyMismatch);
    }
    let entry = roster
        .iter()
        .find(|candidate| candidate.node_id == hello.node_id)
        .ok_or(RefusalCode::NotAdmitted)?;
    if entry.public_key != hello.public_key {
        return Err(RefusalCode::KeyMismatch);
    }
    match verify_signature(&hello.public_key, &hello_sign_bytes(hello), &hello.signature) {
        Ok(true) => Ok(()),
        Ok(false) => Err(RefusalCode::BadSignature),
        Err(code) => Err(code),
    }
}

fn admit_entry(admit: &Admit, hub_node_id: &str, roster: &RosterStore) -> std::result::Result<RosterEntry, RefusalCode> {
    let key_bytes = decode_hex_array::<32>(&admit.public_key)?;
    let node_id = derive_node_id(&key_bytes);
    let role = if node_id == hub_node_id { Role::Operator } else { admit.role };
    let entry = RosterEntry {
        node_id,
        public_key: aankh_protocol::hex::encode(&key_bytes),
        name: admit.name.clone(),
        tags: admit.tags.clone(),
        role,
    };
    match roster.admit(&entry) {
        Ok(_) => Ok(entry),
        Err(err) => {
            error!(%err, "roster admit store failed");
            Err(RefusalCode::BadAdmission)
        }
    }
}

async fn refuse_frame<S>(ws: &mut WebSocketStream<S>, identity: &HubIdentity, seq: &mut SeqState, code: RefusalCode)
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let envelope = envelope_for(identity.epoch, &identity.node_id, seq, Message::Refused(Refused { code }));
    if send_envelope(ws, &envelope).await.is_err() {
        return;
    }
    let _ = ws.close(None).await;
}

fn broadcast_if_changed(roster: &RosterStore, handles: &Handles, state: &mut BroadcastState) {
    let version = match roster.version() {
        Ok(version) => version,
        Err(err) => {
            error!(%err, "roster version read failed");
            return;
        }
    };
    if version == state.version {
        return;
    }
    state.version = version;
    let current = match roster.entries() {
        Ok(entries) => entries,
        Err(err) => {
            error!(%err, "roster read failed");
            return;
        }
    };
    let (added, revoked) = diff_roster(&state.sent, &current);
    state.sent = current;
    if added.is_empty() && revoked.is_empty() {
        return;
    }
    let update = RosterUpdate { added, revoked };
    for handle in lock(handles).iter() {
        let _ = handle.tx.send(Outgoing::Frame(Message::RosterUpdate(update.clone())));
    }
    for node_id in &update.revoked {
        for handle in lock(handles).iter() {
            if handle.node_id == *node_id {
                let _ = handle.tx.send(Outgoing::Shutdown(Message::Refused(Refused { code: RefusalCode::Revoked })));
            }
        }
    }
    for entry in update.added.iter().filter(|entry| entry.role != Role::Operator) {
        for handle in lock(handles).iter() {
            if handle.viewer && handle.node_id == entry.node_id {
                let _ = handle.tx.send(Outgoing::Shutdown(Message::Refused(Refused {
                    code: RefusalCode::NotAuthorized,
                })));
            }
        }
    }
    info!(added = update.added.len(), revoked = update.revoked.len(), "roster update broadcast");
}

fn diff_roster(previous: &[RosterEntry], current: &[RosterEntry]) -> (Vec<RosterEntry>, Vec<String>) {
    let added: Vec<RosterEntry> = current.iter().filter(|entry| !previous.contains(entry)).cloned().collect();
    let revoked: Vec<String> = previous
        .iter()
        .filter(|old| !current.iter().any(|entry| entry.node_id == old.node_id))
        .map(|old| old.node_id.clone())
        .collect();
    (added, revoked)
}
