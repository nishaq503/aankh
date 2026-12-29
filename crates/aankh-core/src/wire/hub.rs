use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::task::Poll;
use std::time::Duration;

use anyhow::Context;
use anyhow::Result;
use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;
use tokio::io::ReadBuf;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio::sync::Notify;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;
use tokio::sync::mpsc;
use tokio::sync::watch;
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::accept_async_with_config;
use tokio_tungstenite::tungstenite::protocol::Role as WebSocketRole;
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
use crate::wire::storage;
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
use aankh_protocol::RunReadError;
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
const PRE_AUTH_LIMIT: usize = 16 * 1024;
const MAX_PENDING_HANDSHAKES: usize = 64;
const OUTGOING_CAPACITY: usize = 64;

#[derive(Debug, Clone)]
pub struct HubIdentity {
    pub node_id: String,
    pub epoch: u64,
    pub key: NodeKey,
    pub storage_address: Option<String>,
}

enum Outgoing {
    Frame(Message),
    Shutdown(Message),
}

#[derive(Debug)]
pub enum HubEvent {
    DurableStepResult {
        sender: String,
        result: StepResult,
        reply: tokio::sync::oneshot::Sender<anyhow::Result<bool>>,
    },
    NodeConnected(String),
    NodeDisconnected(String),
    WeightFetchResult(WeightFetchResult),
}

struct ConnHandle {
    conn_id: usize,
    node_id: String,
    viewer: bool,
    tx: mpsc::Sender<Outgoing>,
    disconnect: watch::Sender<bool>,
}

type Handles = Arc<Mutex<Vec<ConnHandle>>>;

fn lock(handles: &Handles) -> MutexGuard<'_, Vec<ConnHandle>> {
    handles.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn enqueue(handle: &ConnHandle, message: Outgoing) -> bool {
    if handle.tx.try_send(message).is_err() {
        warn!(node_id = %handle.node_id, "outgoing queue unavailable; disconnecting client");
        let _ = handle.disconnect.send_replace(true);
        false
    } else {
        true
    }
}

fn notify_viewers(handles: &Handles, node_id: &str, connected: bool) {
    let status = Message::CockpitNodeStatus(CockpitNodeStatus {
        node_id: node_id.to_owned(),
        connected,
    });
    for handle in lock(handles).iter() {
        if handle.viewer {
            enqueue(handle, Outgoing::Frame(status.clone()));
        }
    }
}

struct SessionChannels {
    conn_id: usize,
    tx: mpsc::Sender<Outgoing>,
    rx: mpsc::Receiver<Outgoing>,
    disconnect: watch::Sender<bool>,
    disconnect_rx: watch::Receiver<bool>,
}

struct ConnContext {
    acceptor: TlsAcceptor,
    identity: HubIdentity,
    roster: Arc<RosterStore>,
    hub_state: Arc<HubState>,
    handles: Handles,
    changed: Arc<Notify>,
    event_tx: mpsc::Sender<HubEvent>,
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
    dispatch_rx: mpsc::Receiver<(String, Message)>,
    event_tx: mpsc::Sender<HubEvent>,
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
    dispatch_rx: mpsc::Receiver<(String, Message)>,
    event_tx: mpsc::Sender<HubEvent>,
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
    let pending = Arc::new(Semaphore::new(MAX_PENDING_HANDSHAKES));
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, peer)) => {
                        let Ok(permit) = Arc::clone(&pending).try_acquire_owned() else {
                            warn!(%peer, "too many pending handshakes");
                            continue;
                        };
                        next_conn_id = next_conn_id.wrapping_add(1);
                        let (tx, rx) = mpsc::channel(OUTGOING_CAPACITY);
                        let (disconnect, disconnect_rx) = watch::channel(false);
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
                        let channels = SessionChannels { conn_id: next_conn_id, tx, rx, disconnect, disconnect_rx };
                        tokio::spawn(handle_connection(stream, peer, ctx, channels, permit));
                    }
                    Err(err) => error!(%err, "hub wire accept failed"),
                }
            }
            dispatched = dispatch_rx.recv() => {
                if let Some((node_id, message)) = dispatched {
                    let handles = lock(&handles);
                    if let Some(handle) = handles.iter().find(|handle| handle.node_id == node_id && !handle.viewer) {
                        if !enqueue(handle, Outgoing::Frame(message)) {
                            for handle in handles.iter().filter(|handle| handle.node_id == node_id && !handle.viewer) {
                                let _ = handle.disconnect.send_replace(true);
                            }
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

async fn handle_connection(stream: TcpStream, peer: SocketAddr, ctx: ConnContext, channels: SessionChannels, permit: OwnedSemaphorePermit) {
    if let Err(err) = session(stream, peer, ctx, channels, permit).await {
        warn!(%err, %peer, "hub wire connection ended");
    }
}

struct AuthStream<S> {
    inner: S,
    header_match: u8,
    header_complete: bool,
    read_ahead: Vec<u8>,
    read_ahead_offset: usize,
}

impl<S: AsyncRead + Unpin> AsyncRead for AuthStream<S> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if !self.header_complete {
            let mut chunk = [0u8; 4096];
            let capacity = buf.remaining().min(chunk.len());
            let mut limited = ReadBuf::new(&mut chunk[..capacity]);
            return match Pin::new(&mut self.inner).poll_read(cx, &mut limited) {
                Poll::Ready(Ok(())) => {
                    let bytes = limited.filled();
                    let mut header_len = bytes.len();
                    for (index, &byte) in bytes.iter().enumerate() {
                        self.header_match = match (self.header_match, byte) {
                            (1, b'\n') => 2,
                            (2, b'\r') => 3,
                            (3, b'\n') => 4,
                            (_, b'\r') => 1,
                            _ => 0,
                        };
                        if self.header_match == 4 {
                            self.header_complete = true;
                            header_len = index + 1;
                            break;
                        }
                    }
                    buf.put_slice(&bytes[..header_len]);
                    self.read_ahead.extend_from_slice(&bytes[header_len..]);
                    Poll::Ready(Ok(()))
                }
                other => other,
            };
        }
        if self.read_ahead_offset < self.read_ahead.len() {
            let byte = self.read_ahead[self.read_ahead_offset];
            self.read_ahead_offset += 1;
            buf.put_slice(&[byte]);
            return Poll::Ready(Ok(()));
        }
        let mut byte = [0u8; 1];
        let mut limited = ReadBuf::new(&mut byte);
        match Pin::new(&mut self.inner).poll_read(cx, &mut limited) {
            Poll::Ready(Ok(())) => {
                buf.put_slice(limited.filled());
                Poll::Ready(Ok(()))
            }
            other => other,
        }
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for AuthStream<S> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

struct Authenticated {
    ws: WebSocketStream<AuthStream<tokio_rustls::server::TlsStream<TcpStream>>>,
    seq: SeqState,
    hello: Hello,
}

fn hub_ws_config() -> WebSocketConfig {
    WebSocketConfig::default()
        .max_frame_size(Some(PRE_AUTH_LIMIT))
        .max_message_size(Some(PRE_AUTH_LIMIT))
}

async fn accept_websocket<S: AsyncRead + AsyncWrite + Unpin>(stream: S) -> Result<WebSocketStream<AuthStream<S>>> {
    accept_async_with_config(
        AuthStream {
            inner: stream,
            header_match: 0,
            header_complete: false,
            read_ahead: Vec::new(),
            read_ahead_offset: 0,
        },
        Some(hub_ws_config()),
    )
    .await
    .context("websocket accept")
}

async fn authenticated_websocket<S: AsyncRead + AsyncWrite + Unpin>(ws: WebSocketStream<AuthStream<S>>) -> WebSocketStream<S> {
    let AuthStream {
        inner,
        mut read_ahead,
        read_ahead_offset,
        ..
    } = ws.into_inner();
    drop(read_ahead.drain(..read_ahead_offset));
    let config = WebSocketConfig::default()
        .max_frame_size(Some(HUB_FRAME_LIMIT))
        .max_message_size(Some(HUB_FRAME_LIMIT));
    WebSocketStream::from_partially_read(inner, read_ahead, WebSocketRole::Server, Some(config)).await
}

async fn handshake(stream: TcpStream, ctx: &ConnContext) -> Result<Option<Authenticated>> {
    let tls = ctx.acceptor.accept(stream).await.context("tls accept")?;
    let mut ws = accept_websocket(tls).await?;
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

async fn session(stream: TcpStream, peer: SocketAddr, ctx: ConnContext, channels: SessionChannels, permit: OwnedSemaphorePermit) -> Result<()> {
    let SessionChannels {
        conn_id,
        tx,
        rx,
        disconnect,
        disconnect_rx,
    } = channels;
    let authenticated = tokio::time::timeout(tls::HANDSHAKE_TIMEOUT, handshake(stream, &ctx))
        .await
        .context("handshake timed out")??;
    drop(permit);
    let Some(Authenticated { ws, mut seq, hello }) = authenticated else {
        return Ok(());
    };
    let mut ws = authenticated_websocket(ws).await;
    let node_id = hello.node_id.clone();
    let viewer = hello.viewer;
    lock(&ctx.handles).push(ConnHandle {
        conn_id,
        node_id: node_id.clone(),
        viewer,
        tx,
        disconnect,
    });
    let entries = match ctx.roster.entries().context("read roster") {
        Ok(entries) => entries,
        Err(error) => {
            lock(&ctx.handles).retain(|handle| handle.conn_id != conn_id);
            return Err(error);
        }
    };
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
    let welcome = envelope_for(
        ctx.identity.epoch,
        &ctx.identity.node_id,
        &mut seq,
        Message::Welcome(Welcome { roster: entries }),
    );
    let sent = tokio::time::timeout(tls::HANDSHAKE_TIMEOUT, send_envelope(&mut ws, &welcome))
        .await
        .context("welcome timed out")
        .and_then(|result| result);
    if let Err(error) = sent {
        lock(&ctx.handles).retain(|handle| handle.conn_id != conn_id);
        return Err(error);
    }
    info!(node_id = %node_id, %peer, name = ?hello.name, viewer, "node connected");
    if !viewer {
        notify_viewers(&ctx.handles, &node_id, true);
        if ctx.event_tx.send(HubEvent::NodeConnected(node_id.clone())).await.is_err() {
            lock(&ctx.handles).retain(|handle| handle.conn_id != conn_id);
            notify_viewers(&ctx.handles, &node_id, false);
            anyhow::bail!("engine event channel closed");
        }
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
        disconnect_rx,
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
    rx: mpsc::Receiver<Outgoing>,
    disconnect_rx: watch::Receiver<bool>,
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
            mut disconnect_rx,
        } = self;
        let mut shutdown = ctx.shutdown.clone();
        let mut result_prefix = 0;
        let run = async {
            loop {
                if *shutdown.borrow() {
                    break;
                }
                tokio::select! {
                    incoming = recv_envelope(&mut ws) => {
                        match incoming {
                            Ok(Some(frame)) => {
                                if !handle_frame(&mut ws, &ctx, &mut seq, viewer, &node_id, &mut result_prefix, frame).await {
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
        };
        tokio::select! {
            () = run => {},
            () = async {
                if !*disconnect_rx.borrow() {
                    let _ = disconnect_rx.changed().await;
                }
            } => {},
        }
        lock(&ctx.handles).retain(|handle| handle.conn_id != conn_id);
        let still_connected = lock(&ctx.handles).iter().any(|handle| handle.node_id == node_id && !handle.viewer);
        if !still_connected && !viewer {
            notify_viewers(&ctx.handles, &node_id, false);
            if ctx.event_tx.send(HubEvent::NodeDisconnected(node_id)).await.is_err() {
                warn!("engine event channel closed before disconnect notification");
            }
        }
    }
}

async fn handle_frame<S>(
    ws: &mut WebSocketStream<S>,
    ctx: &ConnContext,
    seq: &mut SeqState,
    viewer: bool,
    node_id: &str,
    result_prefix: &mut u64,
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
        request @ (Message::RunFilesRequest(_) | Message::RunFileRequest(_)) if operator && viewer => {
            let outcome = if let Some(address) = ctx.identity.storage_address.as_deref() {
                match Box::pin(storage::read_run(
                    address,
                    &ctx.identity.key,
                    ctx.identity.epoch,
                    request,
                    Duration::from_secs(5),
                ))
                .await
                {
                    Ok(message @ (Message::RunFiles(_) | Message::RunFileData(_))) => message,
                    outcome => {
                        warn!(?outcome, "read Run provenance from Storage failed");
                        Message::RunReadError(RunReadError {
                            reason: "Storage could not read this Run provenance".to_owned(),
                        })
                    }
                }
            } else {
                Message::RunReadError(RunReadError {
                    reason: "The Hub has no Storage address configured".to_owned(),
                })
            };
            let envelope = envelope_for(ctx.identity.epoch, &ctx.identity.node_id, seq, outcome);
            send_envelope(ws, &envelope).await.is_ok()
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
            if batch.samples.len() > crate::telemetry::MAX_BATCH_SAMPLES
                || batch.shed_total.is_some_and(|total| total > i64::MAX as u64)
                || batch
                    .samples
                    .iter()
                    .try_fold(0usize, |total, sample| total.checked_add(sample.payload.len()))
                    .is_none_or(|bytes| bytes > crate::telemetry::MAX_BATCH_BYTES)
            {
                refuse_frame(ws, &ctx.identity, seq, RefusalCode::ProtocolViolation).await;
                return false;
            }
            let mut parsed: Vec<(u64, SamplePayload)> = Vec::with_capacity(batch.samples.len());
            for sample in &batch.samples {
                match serde_json::from_str::<SamplePayload>(&sample.payload) {
                    Ok(payload) => parsed.push((sample.seq, payload)),
                    Err(error) => {
                        warn!(%error, seq = sample.seq, "telemetry sample payload unparseable");
                        refuse_frame(ws, &ctx.identity, seq, RefusalCode::Malformed).await;
                        return false;
                    }
                }
            }
            let persisted = ctx.hub_state.record_telemetry_batch(node_id, &parsed).and_then(|up_to| {
                if let Some(total) = batch.shed_total {
                    ctx.hub_state.record_telemetry_shed(node_id, total)?;
                }
                Ok((up_to, ctx.hub_state.telemetry_shed(node_id)?))
            });
            let shed_total = match persisted {
                Ok((up_to, shed_total)) => {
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
                    shed_total
                }
                Err(error) => {
                    error!(%error, "telemetry batch persist failed");
                    return false;
                }
            };

            let handles = lock(&ctx.handles);
            let mut viewers = handles.iter().filter(|handle| handle.viewer).peekable();
            if viewers.peek().is_some() {
                let samples: Vec<SamplePayload> = parsed.into_iter().map(|(_, payload)| payload).collect();
                for handle in viewers {
                    let message = CockpitTelemetry {
                        node_id: node_id.to_owned(),
                        samples: samples.clone(),
                        shed_total,
                    };
                    enqueue(handle, Outgoing::Frame(Message::CockpitTelemetry(message)));
                }
            }
            true
        }
        Message::StepResult(delivery) if !viewer => {
            let result = delivery.result;
            if result.outbox_id <= delivery.previous {
                refuse_frame(ws, &ctx.identity, seq, RefusalCode::Malformed).await;
                return false;
            }
            if delivery.previous == 0 {
                *result_prefix = 0;
            }
            let (reply, received) = tokio::sync::oneshot::channel();
            if ctx
                .event_tx
                .send(HubEvent::DurableStepResult {
                    sender: node_id.to_owned(),
                    result: result.clone(),
                    reply,
                })
                .await
                .is_err()
            {
                warn!(run_id = %result.run_id, step_id = %result.step_id, "engine event channel closed; step result not acknowledged");
                return false;
            }
            match received.await {
                Ok(Ok(true)) => {}
                Ok(Ok(false)) => {
                    warn!(run_id = %result.run_id, step_id = %result.step_id, "step result rejected; not acknowledged");
                    return true;
                }
                Ok(Err(error)) => {
                    error!(%error, run_id = %result.run_id, step_id = %result.step_id, "step result persistence failed; not acknowledged");
                    return false;
                }
                Err(error) => {
                    error!(%error, run_id = %result.run_id, step_id = %result.step_id, "step result application interrupted; not acknowledged");
                    return false;
                }
            }
            if delivery.previous != *result_prefix {
                return true;
            }
            *result_prefix = result.outbox_id;
            let envelope = envelope_for(
                ctx.identity.epoch,
                &ctx.identity.node_id,
                seq,
                Message::Ack(Ack {
                    up_to: *result_prefix,
                    kind: "step_prefix".to_owned(),
                }),
            );
            send_envelope(ws, &envelope).await.is_ok()
        }
        Message::WeightFetchResult(result) if !viewer => {
            if ctx.event_tx.send(HubEvent::WeightFetchResult(result.clone())).await.is_err() {
                warn!(model = %result.model, "engine event channel closed; weight fetch result not accepted");
                return false;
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
        | Message::RunFilesRequest(_)
        | Message::RunFileRequest(_)
        | Message::HitlResolve(_)
        | Message::HitlReframe(_)
        | Message::LabRequest
        | Message::LabUpdate(_)
        | Message::TelemetryBatch(_)
        | Message::StoragePressure(_)
        | Message::StepResult(_)
        | Message::WeightFetchResult(_)
        | Message::HubHandoffRequest => {
            refuse_frame(ws, &ctx.identity, seq, RefusalCode::NotAuthorized).await;
            false
        }
        other => {
            debug!(?other, %node_id, "ignoring node frame");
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
    if update
        .mappings
        .iter()
        .flat_map(|mapping| &mapping.entries)
        .any(|entry| entry.source.as_ref().is_some_and(|source| source.content_id().is_none()))
    {
        return Err("invalid source digest".to_owned());
    }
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
    let handles = lock(handles);
    if !handles.iter().any(|handle| handle.viewer) {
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
    for handle in handles.iter().filter(|handle| handle.viewer) {
        enqueue(handle, Outgoing::Frame(Message::RunsSnapshot(snapshot.clone())));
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
            shed_total: ctx.hub_state.telemetry_shed(&entry.node_id)?,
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
        enqueue(handle, Outgoing::Frame(Message::RosterUpdate(update.clone())));
    }
    for node_id in &update.revoked {
        for handle in lock(handles).iter() {
            if handle.node_id == *node_id {
                enqueue(handle, Outgoing::Shutdown(Message::Refused(Refused { code: RefusalCode::Revoked })));
            }
        }
    }
    for entry in update.added.iter().filter(|entry| entry.role != Role::Operator) {
        for handle in lock(handles).iter() {
            if handle.viewer && handle.node_id == entry.node_id {
                enqueue(
                    handle,
                    Outgoing::Shutdown(Message::Refused(Refused {
                        code: RefusalCode::NotAuthorized,
                    })),
                );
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

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::FutureExt;
    use futures_util::SinkExt;
    use futures_util::StreamExt;
    use tokio_tungstenite::tungstenite::Message as WsMessage;
    use tokio_tungstenite::tungstenite::protocol::Role as WsRole;

    fn context(role: Role) -> Result<(ConnContext, mpsc::Receiver<HubEvent>, watch::Sender<bool>)> {
        let key = NodeKey::generate();
        let roster = Arc::new(RosterStore::open(std::path::Path::new(":memory:"))?);
        roster.admit(&RosterEntry {
            node_id: "node".to_owned(),
            public_key: "key".to_owned(),
            name: None,
            tags: vec![],
            role,
        })?;
        let (event_tx, event_rx) = mpsc::channel(1);
        let (shutdown_tx, shutdown) = watch::channel(false);
        Ok((
            ConnContext {
                acceptor: tls::acceptor(&key)?,
                identity: HubIdentity {
                    node_id: key.node_id(),
                    epoch: 1,
                    key,
                    storage_address: None,
                },
                roster,
                hub_state: Arc::new(HubState::open(std::path::Path::new(":memory:"))?),
                handles: Arc::new(Mutex::new(Vec::new())),
                changed: Arc::new(Notify::new()),
                event_tx,
                shutdown,
                pressure: Arc::new(Mutex::new(None)),
            },
            event_rx,
            shutdown_tx,
        ))
    }

    fn step_result() -> StepResult {
        StepResult {
            run_id: "run".to_owned(),
            step_id: "step".to_owned(),
            attempt: 1,
            dispatch_id: "dispatch".to_owned(),
            output: Some("done".to_owned()),
            port: None,
            error: None,
            request: None,
            outbox_id: 7,
        }
    }

    async fn sockets(config: Option<WebSocketConfig>) -> (WebSocketStream<tokio::io::DuplexStream>, WebSocketStream<tokio::io::DuplexStream>) {
        let (server, client) = tokio::io::duplex(128 * 1024);
        let server = WebSocketStream::from_raw_socket(server, WsRole::Server, config).await;
        let client = WebSocketStream::from_raw_socket(client, WsRole::Client, None).await;
        (server, client)
    }

    async fn upgraded_sockets() -> Result<(WebSocketStream<AuthStream<tokio::io::DuplexStream>>, WebSocketStream<tokio::io::DuplexStream>)> {
        let (server, client) = tokio::io::duplex(128 * 1024);
        let (server, client) = tokio::join!(accept_websocket(server), tokio_tungstenite::client_async("ws://localhost/", client));
        let (client, _) = client?;
        Ok((server?, client))
    }

    #[tokio::test]
    async fn websocket_upgrade_accepts_normal_request_and_first_frame() -> Result<()> {
        let (mut server, mut client) = upgraded_sockets().await?;
        client.send(WsMessage::Text("hello".into())).await?;
        anyhow::ensure!(
            server.next().await.context("missing first frame")?? == WsMessage::Text("hello".into()),
            "unexpected first frame"
        );
        Ok(())
    }

    #[tokio::test]
    async fn upgrade_preserves_pipelined_frames_across_authentication() -> Result<()> {
        use tokio::io::AsyncWriteExt;

        fn frame(payload: &[u8]) -> Result<Vec<u8>> {
            let mask = [1u8, 2, 3, 4];
            let mut frame = vec![0x81, 0x80 | u8::try_from(payload.len())?];
            frame.extend_from_slice(&mask);
            frame.extend(payload.iter().enumerate().map(|(index, byte)| *byte ^ mask[index % mask.len()]));
            Ok(frame)
        }

        let (server, mut client) = tokio::io::duplex(128 * 1024);
        let header = b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n";
        let split = header.len() - 2;
        client.write_all(&header[..split]).await?;
        let accept = accept_websocket(server);
        tokio::pin!(accept);
        anyhow::ensure!(
            futures_util::poll!(accept.as_mut()).is_pending(),
            "upgrade completed before receiving the full header"
        );
        let mut tail = header[split..].to_vec();
        for payload in [b"hello".as_slice(), b"auth", b"after"] {
            tail.extend_from_slice(&frame(payload)?);
        }
        client.write_all(&tail).await?;
        let mut ws = accept.await?;
        anyhow::ensure!(!ws.get_ref().read_ahead.is_empty(), "pipelined frames were not read ahead");
        anyhow::ensure!(
            ws.next().await.context("missing hello")?? == WsMessage::Text("hello".into()),
            "unexpected hello frame"
        );
        anyhow::ensure!(
            ws.next().await.context("missing auth")?? == WsMessage::Text("auth".into()),
            "unexpected auth frame"
        );
        let mut ws = authenticated_websocket(ws).await;
        anyhow::ensure!(
            ws.next().await.context("missing pipelined frame")?? == WsMessage::Text("after".into()),
            "unexpected pipelined frame"
        );
        Ok(())
    }

    #[tokio::test]
    async fn pre_authentication_rejects_oversized_websocket_message() -> Result<()> {
        let (mut server, mut client) = upgraded_sockets().await?;
        client.send(WsMessage::Text("x".repeat(PRE_AUTH_LIMIT + 1).into())).await?;
        anyhow::ensure!(
            server.next().await.context("missing websocket frame")?.is_err(),
            "oversized pre-authentication frame was accepted"
        );
        Ok(())
    }

    #[tokio::test]
    async fn authentication_limit_transition_preserves_pipelined_frames() -> Result<()> {
        let (mut server, mut client) = upgraded_sockets().await?;
        client.send(WsMessage::Text("auth".into())).await?;
        let large = "x".repeat(PRE_AUTH_LIMIT + 1);
        client.send(WsMessage::Text(large.clone().into())).await?;
        anyhow::ensure!(
            server.next().await.context("missing first frame")?? == WsMessage::Text("auth".into()),
            "unexpected authentication frame"
        );
        let mut server = authenticated_websocket(server).await;
        anyhow::ensure!(
            server.next().await.context("missing pipelined frame")?? == WsMessage::Text(large.into()),
            "unexpected pipelined frame"
        );
        Ok(())
    }

    #[tokio::test]
    async fn pending_handshakes_are_limited() -> Result<()> {
        use tokio::io::AsyncReadExt;
        let key = NodeKey::generate();
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let roster = Arc::new(RosterStore::open(std::path::Path::new(":memory:"))?);
        let state = Arc::new(HubState::open(std::path::Path::new(":memory:"))?);
        let identity = HubIdentity {
            node_id: key.node_id(),
            epoch: 1,
            key,
            storage_address: None,
        };
        let (_dispatch_tx, dispatch_rx) = mpsc::channel(1);
        let (event_tx, _events) = mpsc::channel(1);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let server = tokio::spawn(serve_with_listener(listener, roster, identity, state, dispatch_rx, event_tx, shutdown_rx));
        let mut pending = Vec::new();
        for _ in 0..MAX_PENDING_HANDSHAKES {
            pending.push(TcpStream::connect(address).await?);
        }
        let mut extra = TcpStream::connect(address).await?;
        let mut byte = [0];
        anyhow::ensure!(
            tokio::time::timeout(Duration::from_secs(2), extra.read(&mut byte)).await?? == 0,
            "excess connection was not closed"
        );
        shutdown_tx.send(true)?;
        server.await??;
        Ok(())
    }

    #[test]
    fn full_outgoing_queue_disconnects_without_discarding_queued_message() {
        let (tx, mut rx) = mpsc::channel(1);
        let (disconnect, disconnected) = watch::channel(false);
        let handle = ConnHandle {
            conn_id: 1,
            node_id: "node".to_owned(),
            viewer: false,
            tx,
            disconnect,
        };
        assert!(enqueue(&handle, Outgoing::Frame(Message::RunsRequest)));
        assert!(!enqueue(&handle, Outgoing::Frame(Message::CockpitRequest)));
        assert!(*disconnected.borrow());
        assert!(matches!(rx.try_recv(), Ok(Outgoing::Frame(Message::RunsRequest))));
    }

    #[tokio::test]
    async fn node_cannot_use_operator_commands_and_viewer_cannot_send_results() -> Result<()> {
        let (ctx, mut events, _shutdown) = context(Role::Node)?;
        let (mut server, mut client) = sockets(None).await;
        let mut seq = SeqState::default();
        let frame = envelope_for(1, "node", &mut SeqState::default(), Message::LabRequest);
        anyhow::ensure!(
            !handle_frame(&mut server, &ctx, &mut seq, false, "node", &mut 0, frame).await,
            "invalid frame was accepted"
        );
        anyhow::ensure!(
            matches!(
                recv_envelope(&mut client).await?.context("missing server frame")?.payload,
                Message::Refused(Refused {
                    code: RefusalCode::NotAuthorized
                })
            ),
            "expected not-authorized refusal"
        );
        anyhow::ensure!(events.try_recv().is_err(), "unauthorized frame emitted an event");

        let (ctx, mut events, _shutdown) = context(Role::Operator)?;
        let (mut server, mut client) = sockets(None).await;
        let mut seq = SeqState::default();
        let frame = envelope_for(
            1,
            "node",
            &mut SeqState::default(),
            Message::StepResult(aankh_protocol::StepResultDelivery {
                previous: 0,
                result: step_result(),
            }),
        );
        anyhow::ensure!(
            !handle_frame(&mut server, &ctx, &mut seq, true, "node", &mut 0, frame).await,
            "viewer result was accepted"
        );
        anyhow::ensure!(
            matches!(
                recv_envelope(&mut client).await?.context("missing server frame")?.payload,
                Message::Refused(Refused {
                    code: RefusalCode::NotAuthorized
                })
            ),
            "expected not-authorized refusal"
        );
        anyhow::ensure!(events.try_recv().is_err(), "unauthorized frame emitted an event");
        Ok(())
    }

    #[tokio::test]
    async fn step_result_waits_for_engine_capacity_before_acknowledgment() -> Result<()> {
        let (ctx, mut events, _shutdown) = context(Role::Node)?;
        ctx.event_tx.try_send(HubEvent::NodeConnected("other".to_owned()))?;
        let (mut server, mut client) = sockets(None).await;
        let mut seq = SeqState::default();
        let frame = envelope_for(
            1,
            "node",
            &mut SeqState::default(),
            Message::StepResult(aankh_protocol::StepResultDelivery {
                previous: 0,
                result: step_result(),
            }),
        );
        let mut result_prefix = 0;
        let pending = handle_frame(&mut server, &ctx, &mut seq, false, "node", &mut result_prefix, frame);
        tokio::pin!(pending);
        anyhow::ensure!(futures_util::poll!(pending.as_mut()).is_pending(), "result did not wait for engine capacity");
        anyhow::ensure!(
            client.next().now_or_never().is_none(),
            "result was acknowledged before engine capacity became available"
        );
        anyhow::ensure!(
            matches!(events.recv().await, Some(HubEvent::NodeConnected(_))),
            "missing queued connection event"
        );
        anyhow::ensure!(futures_util::poll!(pending.as_mut()).is_pending(), "result did not wait for application");
        let Some(HubEvent::DurableStepResult { result, reply, .. }) = events.recv().await else {
            anyhow::bail!("missing expected step result");
        };
        anyhow::ensure!(result.outbox_id == 7, "wrong result delivered");
        anyhow::ensure!(client.next().now_or_never().is_none(), "result acknowledged before durable application");
        reply.send(Ok(true)).map_err(|_| anyhow::anyhow!("application receiver dropped"))?;
        anyhow::ensure!(pending.await, "result frame was rejected");
        anyhow::ensure!(
            matches!(
                recv_envelope(&mut client).await?.context("missing server frame")?.payload,
                Message::Ack(Ack { up_to: 7, kind }) if kind == "step_prefix"
            ),
            "missing expected prefix acknowledgment"
        );
        Ok(())
    }

    #[tokio::test]
    async fn result_prefix_waits_for_a_gap_to_be_filled() -> Result<()> {
        let (ctx, mut events, _shutdown) = context(Role::Node)?;
        let (mut server, mut client) = sockets(None).await;
        let mut seq = SeqState::default();
        let mut outbound = SeqState::default();
        let mut prefix = 0;
        for (id, previous, committed, ack) in [
            (12, 7, true, None),
            (7, 0, false, None),
            (12, 7, true, None),
            (7, 0, true, Some(7)),
            (12, 7, true, Some(12)),
        ] {
            let frame = envelope_for(
                1,
                "node",
                &mut outbound,
                Message::StepResult(aankh_protocol::StepResultDelivery {
                    previous,
                    result: StepResult {
                        outbox_id: id,
                        ..step_result()
                    },
                }),
            );
            let pending = handle_frame(&mut server, &ctx, &mut seq, false, "node", &mut prefix, frame);
            tokio::pin!(pending);
            anyhow::ensure!(futures_util::poll!(pending.as_mut()).is_pending());
            let Some(HubEvent::DurableStepResult { reply, .. }) = events.recv().await else {
                anyhow::bail!("missing step result");
            };
            reply.send(Ok(committed)).map_err(|_| anyhow::anyhow!("application receiver dropped"))?;
            anyhow::ensure!(pending.await);
            if let Some(expected) = ack {
                anyhow::ensure!(matches!(recv_envelope(&mut client).await?.context("missing prefix ACK")?.payload,
                    Message::Ack(Ack { up_to, kind }) if up_to == expected && kind == "step_prefix"));
            } else {
                anyhow::ensure!(client.next().now_or_never().is_none(), "prefix ACK crossed a gap");
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn result_rejection_or_persistence_failure_never_acknowledges() -> Result<()> {
        for (outcome, keep_session) in [(Ok(false), true), (Err(anyhow::anyhow!("write failed")), false)] {
            let (ctx, mut events, _shutdown) = context(Role::Node)?;
            let (mut server, mut client) = sockets(None).await;
            let mut seq = SeqState::default();
            let frame = envelope_for(
                1,
                "node",
                &mut SeqState::default(),
                Message::StepResult(aankh_protocol::StepResultDelivery {
                    previous: 0,
                    result: step_result(),
                }),
            );
            let mut result_prefix = 0;
            let pending = handle_frame(&mut server, &ctx, &mut seq, false, "node", &mut result_prefix, frame);
            tokio::pin!(pending);
            anyhow::ensure!(futures_util::poll!(pending.as_mut()).is_pending());
            let Some(HubEvent::DurableStepResult { reply, .. }) = events.recv().await else {
                anyhow::bail!("missing step result");
            };
            reply.send(outcome).map_err(|_| anyhow::anyhow!("application receiver dropped"))?;
            anyhow::ensure!(pending.await == keep_session, "incorrect session handling after failed result");
            anyhow::ensure!(client.next().now_or_never().is_none(), "failed result was acknowledged");
        }
        Ok(())
    }

    #[test]
    fn invalid_source_digest_does_not_mutate_lab_configuration() -> Result<()> {
        let (ctx, _events, _shutdown) = context(Role::Operator)?;
        let update = LabUpdate {
            tiers: vec!["new".to_owned()],
            mappings: vec![LabMapping {
                role: "new".to_owned(),
                entries: vec![LabMappingEntry {
                    model: "display".to_owned(),
                    footprint_bytes: None,
                    source: Some(aankh_protocol::SourceSpec {
                        registry: "registry".to_owned(),
                        repo: "repo".to_owned(),
                        tag: None,
                        quant: None,
                        sha256: "invalid".to_owned(),
                    }),
                }],
            }],
            migrations: vec![],
        };
        anyhow::ensure!(apply_lab_update(&update, &ctx.hub_state).is_err(), "invalid source digest was accepted");
        anyhow::ensure!(ctx.hub_state.tiers()?.is_empty(), "invalid update mutated tiers");
        Ok(())
    }

    #[tokio::test]
    async fn shed_count_reaches_viewers_and_snapshot_without_samples() -> Result<()> {
        let (ctx, _events, _shutdown) = context(Role::Node)?;
        let (tx, mut rx) = mpsc::channel(2);
        let (disconnect, _) = watch::channel(false);
        lock(&ctx.handles).push(ConnHandle {
            conn_id: 1,
            node_id: "viewer".to_owned(),
            viewer: true,
            tx,
            disconnect,
        });
        let (mut server, mut client) = sockets(None).await;
        let mut seq = SeqState::default();
        let batch = aankh_protocol::TelemetryBatch {
            samples: vec![],
            shed_total: Some(3),
        };
        let frame = envelope_for(1, "node", &mut SeqState::default(), Message::TelemetryBatch(batch));
        anyhow::ensure!(handle_frame(&mut server, &ctx, &mut seq, false, "node", &mut 0, frame).await);
        anyhow::ensure!(matches!(recv_envelope(&mut client).await?.context("missing ack")?.payload, Message::Ack(_)));
        anyhow::ensure!(
            matches!(rx.recv().await, Some(Outgoing::Frame(Message::CockpitTelemetry(report))) if report.samples.is_empty() && report.shed_total == Some(3))
        );
        anyhow::ensure!(cockpit_snapshot(&ctx)?.nodes[0].shed_total == Some(3));
        ctx.hub_state.record_telemetry_shed("node", 0)?;
        anyhow::ensure!(cockpit_snapshot(&ctx)?.nodes[0].shed_total == Some(0));
        anyhow::ensure!(ctx.hub_state.sample_count()? == 0);
        Ok(())
    }

    #[tokio::test]
    async fn viewer_cannot_report_shed_telemetry() -> Result<()> {
        let (ctx, _events, _shutdown) = context(Role::Operator)?;
        let (mut server, mut client) = sockets(None).await;
        let mut seq = SeqState::default();
        let batch = aankh_protocol::TelemetryBatch {
            samples: vec![],
            shed_total: Some(3),
        };
        let frame = envelope_for(1, "node", &mut SeqState::default(), Message::TelemetryBatch(batch));
        anyhow::ensure!(!handle_frame(&mut server, &ctx, &mut seq, true, "node", &mut 0, frame).await);
        anyhow::ensure!(matches!(
            recv_envelope(&mut client).await?.context("missing refusal")?.payload,
            Message::Refused(Refused {
                code: RefusalCode::NotAuthorized
            })
        ));
        anyhow::ensure!(ctx.hub_state.telemetry_shed("node")?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn oversized_telemetry_is_rejected_before_parsing() -> Result<()> {
        let (ctx, _events, _shutdown) = context(Role::Node)?;
        let (mut server, mut client) = sockets(None).await;
        let mut seq = SeqState::default();
        let batch = aankh_protocol::TelemetryBatch {
            samples: vec![aankh_protocol::TelemetrySample {
                seq: 1,
                payload: "x".repeat(crate::telemetry::MAX_BATCH_BYTES + 1),
            }],
            shed_total: None,
        };
        let frame = envelope_for(1, "node", &mut SeqState::default(), Message::TelemetryBatch(batch));
        anyhow::ensure!(
            !handle_frame(&mut server, &ctx, &mut seq, false, "node", &mut 0, frame).await,
            "invalid frame was accepted"
        );
        anyhow::ensure!(
            matches!(
                recv_envelope(&mut client).await?.context("missing server frame")?.payload,
                Message::Refused(Refused {
                    code: RefusalCode::ProtocolViolation
                })
            ),
            "expected protocol-violation refusal"
        );
        anyhow::ensure!(ctx.hub_state.sample_count()? == 0, "oversized batch persisted samples");
        Ok(())
    }

    #[tokio::test]
    async fn malformed_telemetry_neither_persists_nor_acknowledges_a_batch() -> Result<()> {
        let (ctx, _events, _shutdown) = context(Role::Node)?;
        let (mut server, mut client) = sockets(None).await;
        let mut seq = SeqState::default();
        let batch = aankh_protocol::TelemetryBatch {
            samples: vec![
                aankh_protocol::TelemetrySample {
                    seq: 1,
                    payload: r#"{"taken_at_ms":1,"os":{"taken_at_ms":1,"gpus":[]},"engines":[]}"#.to_owned(),
                },
                aankh_protocol::TelemetrySample {
                    seq: 2,
                    payload: "{}".to_owned(),
                },
            ],
            shed_total: None,
        };
        let frame = envelope_for(1, "node", &mut SeqState::default(), Message::TelemetryBatch(batch));
        anyhow::ensure!(
            !handle_frame(&mut server, &ctx, &mut seq, false, "node", &mut 0, frame).await,
            "invalid frame was accepted"
        );
        anyhow::ensure!(
            matches!(
                recv_envelope(&mut client).await?.context("missing server frame")?.payload,
                Message::Refused(Refused { code: RefusalCode::Malformed })
            ),
            "expected malformed-frame refusal"
        );
        anyhow::ensure!(ctx.hub_state.sample_count()? == 0, "malformed batch persisted samples");
        Ok(())
    }

    #[tokio::test]
    async fn closed_engine_channel_never_acknowledges_result() -> Result<()> {
        let (ctx, events, _shutdown) = context(Role::Node)?;
        drop(events);
        let (mut server, mut client) = sockets(None).await;
        let mut seq = SeqState::default();
        let frame = envelope_for(
            1,
            "node",
            &mut SeqState::default(),
            Message::StepResult(aankh_protocol::StepResultDelivery {
                previous: 0,
                result: step_result(),
            }),
        );
        anyhow::ensure!(
            !handle_frame(&mut server, &ctx, &mut seq, false, "node", &mut 0, frame).await,
            "invalid frame was accepted"
        );
        anyhow::ensure!(client.next().now_or_never().is_none(), "result was acknowledged after engine channel closed");
        Ok(())
    }
}
