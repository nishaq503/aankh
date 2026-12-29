use std::time::Duration;

use anyhow::Context;
use anyhow::Result;
use futures_util::SinkExt;
use futures_util::StreamExt;
use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;
use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use aankh_core::identity::NodeKey;
use aankh_core::wire::tls;
use aankh_protocol::Admit;
use aankh_protocol::Auth;
use aankh_protocol::Envelope;
use aankh_protocol::Hello;
use aankh_protocol::Message;
use aankh_protocol::PROTOCOL_VERSION;
use aankh_protocol::Revoke;
use aankh_protocol::RosterOutcome;
use aankh_protocol::SeqState;
use aankh_protocol::WorkflowSubmit;
use aankh_protocol::challenge_sign_bytes;
use aankh_protocol::cockpit::CockpitNodeStatus;
use aankh_protocol::cockpit::CockpitSnapshot;
use aankh_protocol::cockpit::CockpitTelemetry;
use aankh_protocol::cockpit::HitlReframe;
use aankh_protocol::cockpit::HitlResolve;
use aankh_protocol::cockpit::LabSnapshot;
use aankh_protocol::cockpit::LabUpdate;
use aankh_protocol::cockpit::RunsSnapshot;
use aankh_protocol::hello_sign_bytes;
use aankh_protocol::is_implausible_epoch;
use aankh_protocol::is_stale_epoch;

pub const REFRESH_INTERVAL: Duration = Duration::from_secs(30);

const RECONNECT_MIN: Duration = Duration::from_secs(1);
const RECONNECT_MAX: Duration = Duration::from_secs(15);

#[derive(Debug, Clone)]
pub enum WireEvent {
    Connected { epoch: u64, nodes: usize },
    Snapshot(CockpitSnapshot),
    Telemetry(CockpitTelemetry),
    NodeStatus(CockpitNodeStatus),
    Lost { reason: String },
    WorkflowStored { name: String },
    WorkflowRejected { name: String, reason: String },
    Runs(RunsSnapshot),
    HitlResolved { decision_id: String },
    HitlReframed { decision_id: String },
    HitlRejected { decision_id: String, reason: String },
    Lab(LabSnapshot),
    LabOutcome { applied: bool, reason: Option<String> },
    Roster(RosterOutcome),
}

type RunReadReply = oneshot::Sender<Result<Message, String>>;

#[derive(Debug)]
pub enum WireCommand {
    SubmitWorkflow {
        name: String,
        definition: String,
    },
    RequestRuns,
    ReadRun {
        request: Message,
        reply: RunReadReply,
    },
    ResolveHitl {
        decision_id: String,
        choice: String,
        note: Option<String>,
        model: Option<String>,
        role: Option<String>,
        definition: Option<String>,
    },
    ReframeHitl {
        decision_id: String,
        note: String,
    },
    RequestLab,
    UpdateLab(LabUpdate),
    AdmitNode {
        public_key: String,
        name: Option<String>,
        tags: Vec<String>,
    },
    RevokeNode {
        node_id: String,
    },
}

pub async fn run(
    url: String,
    key: NodeKey,
    events: mpsc::Sender<WireEvent>,
    mut commands: mpsc::UnboundedReceiver<WireCommand>,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut backoff = RECONNECT_MIN;
    let mut known_epoch = 0;
    loop {
        if *shutdown.borrow() {
            break;
        }
        let outcome = session(&url, &key, &events, &mut commands, &mut shutdown, &mut known_epoch).await;
        let reason = match outcome {
            Ok(()) if !*shutdown.borrow() => Some("hub closed the link".to_owned()),
            Ok(()) => None,
            Err(error) => Some(error.to_string()),
        };
        if let Some(reason) = reason {
            let _ = events.send(WireEvent::Lost { reason }).await;
        }
        if *shutdown.borrow() {
            break;
        }
        tokio::select! {
            () = tokio::time::sleep(backoff) => {}
            _ = shutdown.changed() => break,
        }
        backoff = (backoff * 2).min(RECONNECT_MAX);
    }
}

async fn session(
    url: &str,
    key: &NodeKey,
    events: &mpsc::Sender<WireEvent>,
    commands: &mut mpsc::UnboundedReceiver<WireCommand>,
    shutdown: &mut watch::Receiver<bool>,
    known_epoch: &mut u64,
) -> Result<()> {
    let mut ws = tokio::time::timeout(tls::HANDSHAKE_TIMEOUT, tls::connect(url, None))
        .await
        .context("connect to hub timed out")?
        .with_context(|| format!("connect to hub {url}"))?;
    let mut seq = SeqState::default();
    let node_id = key.node_id();
    let mut hello = Hello {
        protocol_version: PROTOCOL_VERSION,
        node_id: node_id.clone(),
        public_key: key.public_hex(),
        name: Some("cockpit".to_owned()),
        tags: vec!["cockpit".to_owned()],
        viewer: true,
        signature: String::new(),
    };
    let signature = key.sign(&hello_sign_bytes(&hello));
    hello.signature = aankh_protocol::hex::encode(&signature.to_bytes());
    send_frame(&mut ws, &mut seq, 0, &node_id, Message::Hello(hello)).await?;
    let envelope = recv_frame(&mut ws).await?;
    let Message::Challenge(challenge) = envelope.payload else {
        anyhow::bail!("hub answered hello with {:?}", envelope.payload);
    };
    let challenge_signature = key.sign(&challenge_sign_bytes(&node_id, &challenge.nonce));
    let auth = Auth {
        signature: aankh_protocol::hex::encode(&challenge_signature.to_bytes()),
    };
    send_frame(&mut ws, &mut seq, 0, &node_id, Message::Auth(auth)).await?;
    let envelope = recv_frame(&mut ws).await?;
    let Message::Welcome(welcome) = envelope.payload else {
        anyhow::bail!("hub answered auth with {:?}", envelope.payload);
    };
    let epoch = envelope.epoch;
    if is_stale_epoch(epoch, *known_epoch) || (*known_epoch > 0 && is_implausible_epoch(epoch, *known_epoch)) {
        anyhow::bail!("hub presented stale or implausible epoch authority");
    }
    *known_epoch = epoch;
    let _ = events
        .send(WireEvent::Connected {
            epoch,
            nodes: welcome.roster.len(),
        })
        .await;

    send_frame(&mut ws, &mut seq, epoch, &node_id, Message::CockpitRequest).await?;
    send_frame(&mut ws, &mut seq, epoch, &node_id, Message::RunsRequest).await?;
    let mut refresh = tokio::time::interval(REFRESH_INTERVAL);
    refresh.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut run_read: Option<(Instant, RunReadReply)> = None;
    loop {
        let run_read_deadline = run_read.as_ref().map(|(deadline, _)| *deadline);
        tokio::select! {
            incoming = recv_frame(&mut ws) => {
                let envelope = incoming.context("read hub frame")?;
                if is_stale_epoch(envelope.epoch, *known_epoch) || is_implausible_epoch(envelope.epoch, *known_epoch) {
                    anyhow::bail!("hub presented stale or implausible epoch authority");
                }
                *known_epoch = (*known_epoch).max(envelope.epoch);
                match envelope.payload {
                    Message::CockpitSnapshot(snapshot) => {
                        let _ = events.send(WireEvent::Snapshot(snapshot)).await;
                    }
                    Message::CockpitTelemetry(batch) => {
                        let _ = events.send(WireEvent::Telemetry(batch)).await;
                    }
                    Message::CockpitNodeStatus(status) => {
                        let _ = events.send(WireEvent::NodeStatus(status)).await;
                    }
                    Message::Refused(refused) => {
                        anyhow::bail!("hub refused the viewer session: {:?}", refused.code);
                    }
                    Message::WorkflowStored(stored) => {
                        let _ = events.send(WireEvent::WorkflowStored { name: stored.name }).await;
                    }
                    Message::WorkflowRejected(rejected) => {
                        let _ = events
                            .send(WireEvent::WorkflowRejected {
                                name: rejected.name,
                                reason: rejected.reason,
                            })
                            .await;
                    }
                    Message::RunsSnapshot(snapshot) => {
                        let _ = events.send(WireEvent::Runs(snapshot)).await;
                    }
                    response @ (Message::RunFiles(_) | Message::RunFileData(_) | Message::RunReadError(_)) => {
                        if let Some((_, reply)) = run_read.take() {
                            let result = match response {
                                Message::RunReadError(error) => Err(error.reason),
                                response => Ok(response),
                            };
                            let _ = reply.send(result);
                        }
                    }
                    Message::HitlResolved(resolved) => {
                        let _ = events.send(WireEvent::HitlResolved { decision_id: resolved.decision_id }).await;
                    }
                    Message::HitlReframed(reframed) => {
                        let _ = events.send(WireEvent::HitlReframed { decision_id: reframed.decision_id }).await;
                    }
                    Message::HitlRejected(rejected) => {
                        let _ = events
                            .send(WireEvent::HitlRejected {
                                decision_id: rejected.decision_id,
                                reason: rejected.reason,
                            })
                            .await;
                    }
                    Message::RosterUpdate(_) => {
                        send_frame(&mut ws, &mut seq, *known_epoch, &node_id, Message::CockpitRequest).await?;
                    }
                    Message::LabSnapshot(snapshot) => {
                        let _ = events.send(WireEvent::Lab(snapshot)).await;
                    }
                    Message::LabOutcome(outcome) => {
                        let _ = events.send(WireEvent::LabOutcome { applied: outcome.applied, reason: outcome.reason }).await;
                    }
                    Message::RosterAck(ack) => {
                        let _ = events.send(WireEvent::Roster(ack.outcome)).await;
                    }
                    _ => {}
                }
            }
            () = async {
                if let Some(deadline) = run_read_deadline {
                    tokio::time::sleep_until(deadline).await;
                }
            }, if run_read_deadline.is_some() => {
                if let Some((_, reply)) = run_read.take() {
                    let _ = reply.send(Err("The Hub did not answer the Run provenance request".to_owned()));
                }
                anyhow::bail!("Run provenance request timed out");
            }
            _ = refresh.tick() => {
                send_frame(&mut ws, &mut seq, epoch, &node_id, Message::CockpitRequest).await?;
            }
            command = commands.recv() => {
                let Some(command) = command else {
                    return Ok(());
                };
                match command {
                    WireCommand::SubmitWorkflow { name, definition } => {
                        send_frame(
                            &mut ws,
                            &mut seq,
                            epoch,
                            &node_id,
                            Message::WorkflowSubmit(WorkflowSubmit { name, definition }),
                        )
                        .await?;
                    }
                    WireCommand::RequestRuns => {
                        send_frame(&mut ws, &mut seq, epoch, &node_id, Message::RunsRequest).await?;
                    }
                    WireCommand::ReadRun { request, reply } => {
                        if reply.is_closed() {
                            continue;
                        }
                        if run_read.is_some() {
                            let _ = reply.send(Err("Another Run provenance request is still in progress".to_owned()));
                            continue;
                        }
                        send_frame(&mut ws, &mut seq, epoch, &node_id, request).await?;
                        run_read = Some((Instant::now() + Duration::from_secs(8), reply));
                    }
                    WireCommand::ResolveHitl { decision_id, choice, note, model, role, definition } => {
                        send_frame(
                            &mut ws,
                            &mut seq,
                            epoch,
                            &node_id,
                            Message::HitlResolve(HitlResolve { decision_id, choice, note, model, role, definition }),
                        )
                        .await?;
                    }
                    WireCommand::ReframeHitl { decision_id, note } => {
                        send_frame(&mut ws, &mut seq, epoch, &node_id, Message::HitlReframe(HitlReframe { decision_id, note })).await?;
                    }
                    WireCommand::RequestLab => {
                        send_frame(&mut ws, &mut seq, *known_epoch, &node_id, Message::LabRequest).await?;
                    }
                    WireCommand::UpdateLab(update) => {
                        send_frame(&mut ws, &mut seq, *known_epoch, &node_id, Message::LabUpdate(update)).await?;
                    }
                    WireCommand::AdmitNode { public_key, name, tags } => {
                        let role = aankh_protocol::Role::Node;
                        send_frame(&mut ws, &mut seq, *known_epoch, &node_id, Message::Admit(Admit { public_key, name, tags, role })).await?;
                    }
                    WireCommand::RevokeNode { node_id: target_id } => {
                        send_frame(&mut ws, &mut seq, *known_epoch, &node_id, Message::Revoke(Revoke { node_id: target_id })).await?;
                    }
                }
            }
            _ = shutdown.changed() => return Ok(()),
        }
    }
}

async fn send_frame<S>(ws: &mut WebSocketStream<S>, seq: &mut SeqState, epoch: u64, node_id: &str, payload: Message) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let envelope = Envelope {
        epoch,
        node_id: node_id.to_owned(),
        seq: seq.next_seq(),
        ack: seq.ack(),
        payload,
    };
    let text = serde_json::to_string(&envelope).context("encode cockpit frame")?;
    ws.send(WsMessage::from(text)).await.context("send cockpit frame")?;
    ws.flush().await.context("flush cockpit frame")?;
    Ok(())
}

async fn recv_frame<S>(ws: &mut WebSocketStream<S>) -> Result<Envelope>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    loop {
        let frame = ws.next().await.context("hub frame stream")?;
        let frame = frame.context("hub websocket error")?;
        let WsMessage::Text(data) = frame else { continue };
        let envelope: Envelope = serde_json::from_str(data.as_ref()).context("decode hub envelope")?;
        return Ok(envelope);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aankh_protocol::Challenge;
    use aankh_protocol::RosterEntry;
    use aankh_protocol::Welcome;
    use aankh_protocol::WorkflowRejected;
    use aankh_protocol::WorkflowStored;
    use aankh_protocol::cockpit::CockpitNode;
    use aankh_protocol::cockpit::DecisionSnapshot;
    use aankh_protocol::cockpit::HitlReframed;
    use aankh_protocol::cockpit::HitlRejected;
    use aankh_protocol::cockpit::HitlResolved;
    use aankh_protocol::cockpit::RunSnapshot;
    use aankh_protocol::cockpit::StepSnapshot;
    use anyhow::ensure;
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;
    use tokio::time::timeout;

    const HUB_EPOCH: u64 = 7;
    const NODE_ID: &str = "node-a";

    fn roster_entry() -> RosterEntry {
        RosterEntry {
            node_id: NODE_ID.to_owned(),
            public_key: "cd".repeat(32),
            name: Some("rig-1".to_owned()),
            tags: vec![],
            role: aankh_protocol::Role::Node,
        }
    }

    fn hub_address(hub_key: &NodeKey, port: u16) -> String {
        tls::format_address(&format!("127.0.0.1:{port}"), &hub_key.public_hex())
    }

    async fn send_envelope<S>(ws: &mut WebSocketStream<S>, epoch: u64, payload: Message) -> Result<()>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        let envelope = Envelope {
            epoch,
            node_id: "hub".to_owned(),
            seq: 1,
            ack: None,
            payload,
        };
        let text = serde_json::to_string(&envelope).context("encode hub frame")?;
        ws.send(WsMessage::from(text)).await.context("send hub frame")?;
        ws.flush().await.context("flush hub frame")?;
        Ok(())
    }

    async fn recv_envelope<S>(ws: &mut WebSocketStream<S>) -> Result<Envelope>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        loop {
            let frame = ws.next().await.context("hub recv")?;
            let frame = frame.context("hub ws error")?;
            let WsMessage::Text(data) = frame else { continue };
            return serde_json::from_str(data.as_ref()).context("decode hub frame");
        }
    }

    async fn fake_hub(listener: TcpListener, hub_key: NodeKey, viewer_tx: oneshot::Sender<bool>) -> Result<()> {
        let (stream, _peer) = listener.accept().await.context("accept viewer")?;
        let mut ws = tls::accept(&tls::acceptor(&hub_key)?, stream, None).await.context("viewer handshake")?;
        let hello = recv_envelope(&mut ws).await?;
        let Message::Hello(hello) = hello.payload else {
            anyhow::bail!("expected hello");
        };
        let _ = viewer_tx.send(hello.viewer);
        send_envelope(&mut ws, 0, Message::Challenge(Challenge { nonce: "nonce-1".to_owned() })).await?;
        let auth = recv_envelope(&mut ws).await?;
        ensure!(matches!(auth.payload, Message::Auth(_)), "expected auth");
        send_envelope(&mut ws, HUB_EPOCH, Message::Welcome(Welcome { roster: vec![roster_entry()] })).await?;
        let mut sent = false;
        loop {
            let Ok(envelope) = recv_envelope(&mut ws).await else { break };
            match envelope.payload {
                Message::CockpitRequest if !sent => {
                    sent = true;
                    let snapshot = CockpitSnapshot {
                        hub_node_id: "hub".to_owned(),
                        nodes: vec![CockpitNode {
                            entry: roster_entry(),
                            connected: true,
                            latest: None,
                            shed_total: None,
                        }],
                        high_water: vec![],
                        series: vec![],
                        storage: None,
                    };
                    send_envelope(&mut ws, HUB_EPOCH, Message::CockpitSnapshot(snapshot)).await?;
                    send_envelope(
                        &mut ws,
                        HUB_EPOCH,
                        Message::CockpitTelemetry(CockpitTelemetry {
                            node_id: NODE_ID.to_owned(),
                            samples: vec![],
                            shed_total: None,
                        }),
                    )
                    .await?;
                    send_envelope(
                        &mut ws,
                        HUB_EPOCH,
                        Message::CockpitNodeStatus(CockpitNodeStatus {
                            node_id: NODE_ID.to_owned(),
                            connected: true,
                        }),
                    )
                    .await?;
                }
                Message::WorkflowSubmit(submit) => {
                    let decision = serde_json::from_str::<aankh_core::workflow::Workflow>(&submit.definition)
                        .map_err(|error| error.to_string())
                        .and_then(|workflow| workflow.validate().map_err(|error| error.to_string()).map(|_| ()));
                    match decision {
                        Ok(()) => send_envelope(&mut ws, HUB_EPOCH, Message::WorkflowStored(WorkflowStored { name: submit.name })).await?,
                        Err(reason) => send_envelope(&mut ws, HUB_EPOCH, Message::WorkflowRejected(WorkflowRejected { name: submit.name, reason })).await?,
                    }
                }
                Message::RunsRequest => {
                    send_envelope(&mut ws, HUB_EPOCH, Message::RunsSnapshot(sample_runs_snapshot())).await?;
                }
                Message::RunFilesRequest(request) => {
                    send_envelope(
                        &mut ws,
                        HUB_EPOCH,
                        Message::RunFiles(aankh_protocol::RunFiles {
                            run_id: request.run_id,
                            files: vec![aankh_protocol::RunFile::Events],
                        }),
                    )
                    .await?;
                }
                Message::RunFileRequest(_) => {
                    send_envelope(
                        &mut ws,
                        HUB_EPOCH,
                        Message::RunReadError(aankh_protocol::RunReadError {
                            reason: "Storage unavailable".to_owned(),
                        }),
                    )
                    .await?;
                }
                Message::HitlResolve(resolve) => {
                    if resolve.choice == "approve" {
                        send_envelope(
                            &mut ws,
                            HUB_EPOCH,
                            Message::HitlResolved(HitlResolved {
                                decision_id: resolve.decision_id,
                            }),
                        )
                        .await?;
                    } else {
                        send_envelope(
                            &mut ws,
                            HUB_EPOCH,
                            Message::HitlRejected(HitlRejected {
                                decision_id: resolve.decision_id,
                                reason: "a gate decision does not accept choice rerun".to_owned(),
                            }),
                        )
                        .await?;
                    }
                }
                Message::HitlReframe(reframe) => {
                    send_envelope(
                        &mut ws,
                        HUB_EPOCH,
                        Message::HitlReframed(HitlReframed {
                            decision_id: reframe.decision_id,
                        }),
                    )
                    .await?;
                }
                _ => {}
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn viewer_session_receives_snapshot_telemetry_and_status() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await.context("bind")?;
        let port = listener.local_addr().context("local addr")?.port();
        let hub_key = NodeKey::generate();
        let url = hub_address(&hub_key, port);
        let key = NodeKey::generate();
        let (events_tx, mut events_rx) = mpsc::channel::<WireEvent>(64);
        let (_commands_tx, commands_rx) = mpsc::unbounded_channel::<WireCommand>();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (viewer_tx, viewer_rx) = oneshot::channel::<bool>();
        let hub = tokio::spawn(fake_hub(listener, hub_key, viewer_tx));
        let client = tokio::spawn(run(url, key, events_tx, commands_rx, shutdown_rx));
        let connected = timeout(Duration::from_secs(10), events_rx.recv()).await.context("connected timeout")?;
        match connected {
            Some(WireEvent::Connected { epoch, nodes }) => {
                ensure!(epoch == HUB_EPOCH, "expected epoch {HUB_EPOCH}, got {epoch}");
                ensure!(nodes == 1, "expected 1 roster node, got {nodes}");
            }
            other => anyhow::bail!("expected connected, got {other:?}"),
        }
        let snapshot = timeout(Duration::from_secs(10), events_rx.recv()).await.context("snapshot timeout")?;
        match snapshot {
            Some(WireEvent::Snapshot(snapshot)) => ensure!(snapshot.nodes.len() == 1, "snapshot must carry one node"),
            other => anyhow::bail!("expected snapshot, got {other:?}"),
        }
        let telemetry = timeout(Duration::from_secs(10), events_rx.recv()).await.context("telemetry timeout")?;
        match telemetry {
            Some(WireEvent::Telemetry(batch)) => ensure!(batch.node_id == NODE_ID, "telemetry from {:#?}", batch.node_id),
            other => anyhow::bail!("expected telemetry, got {other:?}"),
        }
        let status = timeout(Duration::from_secs(10), events_rx.recv()).await.context("status timeout")?;
        match status {
            Some(WireEvent::NodeStatus(status)) => ensure!(status.connected, "node marked disconnected"),
            other => anyhow::bail!("expected node status, got {other:?}"),
        }
        let viewer = timeout(Duration::from_secs(10), viewer_rx).await.context("viewer flag timeout")?;
        ensure!(viewer.context("viewer channel")?, "viewer flag must be set");
        shutdown_tx.send(true).context("shutdown send")?;
        client.await.context("client join")?;
        hub.await.context("hub join")??;
        Ok(())
    }

    async fn next_event(events: &mut mpsc::Receiver<WireEvent>) -> Result<WireEvent> {
        let event = timeout(Duration::from_secs(10), events.recv()).await.context("event timeout")?;
        event.context("event channel closed")
    }

    #[tokio::test]
    async fn viewer_submits_workflows_and_receives_decisions() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await.context("bind")?;
        let port = listener.local_addr().context("local addr")?.port();
        let hub_key = NodeKey::generate();
        let url = hub_address(&hub_key, port);
        let key = NodeKey::generate();
        let (events_tx, mut events_rx) = mpsc::channel::<WireEvent>(64);
        let (commands_tx, commands_rx) = mpsc::unbounded_channel::<WireCommand>();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (viewer_tx, viewer_rx) = oneshot::channel::<bool>();
        let hub = tokio::spawn(fake_hub(listener, hub_key, viewer_tx));
        let client = tokio::spawn(run(url, key, events_tx, commands_rx, shutdown_rx));
        ensure!(matches!(next_event(&mut events_rx).await?, WireEvent::Connected { .. }));
        let definition = serde_json::to_string(&crate::editor::demo_doc().to_workflow()).context("encode demo")?;
        commands_tx
            .send(WireCommand::SubmitWorkflow {
                name: "m6".to_owned(),
                definition,
            })
            .context("submit send")?;
        loop {
            if let WireEvent::WorkflowStored { name } = next_event(&mut events_rx).await? {
                ensure!(name == "m6", "stored under {name}");
                break;
            }
        }
        commands_tx
            .send(WireCommand::SubmitWorkflow {
                name: "broken".to_owned(),
                definition: "{\"step\":[]}".to_owned(),
            })
            .context("submit send")?;
        loop {
            if let WireEvent::WorkflowRejected { name, reason } = next_event(&mut events_rx).await? {
                ensure!(name == "broken", "rejected under {name}");
                ensure!(reason.contains("no steps"), "unexpected reason: {reason}");
                break;
            }
        }
        let viewer = timeout(Duration::from_secs(10), viewer_rx).await.context("viewer flag timeout")?;
        ensure!(viewer.context("viewer channel")?, "viewer flag must be set");
        shutdown_tx.send(true).context("shutdown send")?;
        client.await.context("client join")?;
        hub.await.context("hub join")??;
        Ok(())
    }

    #[tokio::test]
    async fn viewer_receives_run_file_results_without_disconnect() -> Result<()> {
        use aankh_protocol::RunFile;
        use aankh_protocol::RunFileRequest;
        use aankh_protocol::RunFilesRequest;

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let hub_key = NodeKey::generate();
        let url = hub_address(&hub_key, listener.local_addr()?.port());
        let (events_tx, mut events_rx) = mpsc::channel(64);
        let (commands_tx, commands_rx) = mpsc::unbounded_channel();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (viewer_tx, _viewer_rx) = oneshot::channel();
        let hub = tokio::spawn(fake_hub(listener, hub_key, viewer_tx));
        let client = tokio::spawn(run(url, NodeKey::generate(), events_tx, commands_rx, shutdown_rx));
        ensure!(matches!(next_event(&mut events_rx).await?, WireEvent::Connected { .. }));

        let run_id = "run-1".to_owned();
        let (reply, response) = oneshot::channel();
        commands_tx.send(WireCommand::ReadRun {
            request: Message::RunFileRequest(RunFileRequest {
                run_id: run_id.clone(),
                file: RunFile::Events,
            }),
            reply,
        })?;
        ensure!(matches!(timeout(Duration::from_secs(2), response).await??, Err(reason) if reason == "Storage unavailable"));
        let (reply, response) = oneshot::channel();
        commands_tx.send(WireCommand::ReadRun {
            request: Message::RunFilesRequest(RunFilesRequest { run_id: run_id.clone() }),
            reply,
        })?;
        ensure!(
            matches!(timeout(Duration::from_secs(2), response).await??, Ok(Message::RunFiles(files)) if files.run_id == run_id && files.files == [RunFile::Events])
        );

        shutdown_tx.send(true)?;
        client.await?;
        hub.await??;
        Ok(())
    }

    fn sample_runs_snapshot() -> RunsSnapshot {
        RunsSnapshot {
            runs: vec![RunSnapshot {
                run_id: "run-1".to_owned(),
                state: "awaiting_decision".to_owned(),
                created_ms: 1,
                updated_ms: 2,
                definition: "{}".to_owned(),
                steps: vec![StepSnapshot {
                    step_id: "gate".to_owned(),
                    origin: "authored".to_owned(),
                    pool_id: None,
                    state: "awaiting_decision".to_owned(),
                    attempts: 0,
                    iterations: 0,
                    node_id: None,
                    port: None,
                    output: None,
                    injected: None,
                    queued_reason: None,
                }],
                budgets: vec![],
            }],
            decisions: vec![DecisionSnapshot {
                decision_id: "dec-1".to_owned(),
                run_id: "run-1".to_owned(),
                step_id: Some("gate".to_owned()),
                kind: "gate".to_owned(),
                state: "open".to_owned(),
                prompt: "ship it?".to_owned(),
                created_ms: 3,
                exchanges: vec![],
            }],
        }
    }

    #[tokio::test]
    async fn viewer_requests_runs_and_round_trips_hitl() -> Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await.context("bind")?;
        let port = listener.local_addr().context("local addr")?.port();
        let hub_key = NodeKey::generate();
        let url = hub_address(&hub_key, port);
        let key = NodeKey::generate();
        let (events_tx, mut events_rx) = mpsc::channel::<WireEvent>(64);
        let (commands_tx, commands_rx) = mpsc::unbounded_channel::<WireCommand>();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (viewer_tx, viewer_rx) = oneshot::channel::<bool>();
        let hub = tokio::spawn(fake_hub(listener, hub_key, viewer_tx));
        let client = tokio::spawn(run(url, key, events_tx, commands_rx, shutdown_rx));
        ensure!(matches!(next_event(&mut events_rx).await?, WireEvent::Connected { .. }));
        loop {
            if let WireEvent::Runs(snapshot) = next_event(&mut events_rx).await? {
                ensure!(snapshot.runs.len() == 1 && snapshot.runs[0].run_id == "run-1", "run missing: {snapshot:?}");
                ensure!(
                    snapshot.decisions.len() == 1 && snapshot.decisions[0].decision_id == "dec-1",
                    "decision missing: {snapshot:?}"
                );
                break;
            }
        }
        commands_tx.send(WireCommand::RequestRuns).context("runs send")?;
        loop {
            if let WireEvent::Runs(_) = next_event(&mut events_rx).await? {
                break;
            }
        }
        commands_tx
            .send(WireCommand::ReframeHitl {
                decision_id: "dec-1".to_owned(),
                note: "look again".to_owned(),
            })
            .context("reframe send")?;
        loop {
            if let WireEvent::HitlReframed { decision_id } = next_event(&mut events_rx).await? {
                ensure!(decision_id == "dec-1", "reframed {decision_id}");
                break;
            }
        }
        commands_tx
            .send(WireCommand::ResolveHitl {
                decision_id: "dec-1".to_owned(),
                choice: "rerun".to_owned(),
                note: None,
                model: None,
                role: None,
                definition: None,
            })
            .context("resolve send")?;
        loop {
            if let WireEvent::HitlRejected { decision_id, reason } = next_event(&mut events_rx).await? {
                ensure!(decision_id == "dec-1" && reason.contains("does not accept"), "rejected: {decision_id} {reason}");
                break;
            }
        }
        commands_tx
            .send(WireCommand::ResolveHitl {
                decision_id: "dec-1".to_owned(),
                choice: "approve".to_owned(),
                note: None,
                model: None,
                role: None,
                definition: None,
            })
            .context("resolve send")?;
        loop {
            if let WireEvent::HitlResolved { decision_id } = next_event(&mut events_rx).await? {
                ensure!(decision_id == "dec-1", "resolved {decision_id}");
                break;
            }
        }
        let viewer = timeout(Duration::from_secs(10), viewer_rx).await.context("viewer flag timeout")?;
        ensure!(viewer.context("viewer channel")?, "viewer flag must be set");
        shutdown_tx.send(true).context("shutdown send")?;
        client.await.context("client join")?;
        hub.await.context("hub join")??;
        Ok(())
    }
}
