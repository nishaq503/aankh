use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use anyhow::Context;
use anyhow::Result;
use rand_core::RngCore;
use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;
use tokio::sync::broadcast;
use tokio::sync::mpsc;
use tokio_tungstenite::WebSocketStream;
use tracing::debug;
use tracing::error;
use tracing::info;

use crate::identity::NodeKey;
use crate::outbox::DEST_HUB;
use crate::outbox::DEST_STORAGE;
use crate::outbox::KIND_STEP;
use crate::outbox::KIND_TELEMETRY;
use crate::outbox::KIND_WEIGHTS;
use crate::outbox::Outbox;
use crate::promotion::read_last_epoch;
use crate::promotion::write_last_epoch;
use crate::roster::RosterStore;
use crate::run::StepRequest;
use crate::run::StepRunner;
use crate::weights;
use crate::wire::envelope_for;
use crate::wire::next_frame;
use crate::wire::peer;
use crate::wire::recv_envelope;
use crate::wire::send_envelope;
use crate::wire::storage;
use crate::wire::tls;

use aankh_protocol::Auth;
use aankh_protocol::Envelope;
use aankh_protocol::Hello;
use aankh_protocol::HubRecord;
use aankh_protocol::JoinReport;
use aankh_protocol::Message;
use aankh_protocol::PROTOCOL_VERSION;
use aankh_protocol::PeerConfirmOutcome;
use aankh_protocol::RefusalCode;
use aankh_protocol::Role;
use aankh_protocol::RosterEntry;
use aankh_protocol::RosterUpdate;
use aankh_protocol::SeqState;
use aankh_protocol::StepDispatch;
use aankh_protocol::StepResult;
use aankh_protocol::StoragePressure;
use aankh_protocol::TelemetryBatch;
use aankh_protocol::WeightFetchResult;
use aankh_protocol::Welcome;
use aankh_protocol::challenge_sign_bytes;
use aankh_protocol::hello_sign_bytes;
use aankh_protocol::is_implausible_epoch;
use aankh_protocol::is_stale_epoch;

#[derive(Debug, Clone)]
pub struct NodeClientConfig {
    pub hub_address: String,
    pub storage_address: Option<String>,
    pub node_key: NodeKey,
    pub name: Option<String>,
    pub tags: Vec<String>,
    pub weights: Option<Arc<crate::weights::WeightCache>>,
    pub pressure: Option<Arc<storage::StorageStore>>,
}

#[derive(Debug, Default)]
pub struct NodeState {
    epoch: AtomicU64,
    epoch_file: Mutex<Option<PathBuf>>,
    roster: Mutex<Vec<RosterEntry>>,
    roster_store: Mutex<Option<Arc<RosterStore>>>,
    join: Mutex<Option<JoinReport>>,
    join_degraded: AtomicBool,
    stale_rejections: AtomicU64,
    last_refusal: Mutex<Option<RefusalCode>>,
}

impl NodeState {
    pub fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Relaxed)
    }

    pub fn set_epoch_file(&self, path: PathBuf) -> Result<()> {
        let epoch = read_last_epoch(&path)?;
        self.epoch.fetch_max(epoch, Ordering::Relaxed);
        *lock(&self.epoch_file) = Some(path);
        Ok(())
    }

    pub fn set_roster_store(&self, store: Arc<RosterStore>) {
        *lock(&self.roster_store) = Some(store);
    }

    pub fn roster(&self) -> Vec<RosterEntry> {
        lock(&self.roster).clone()
    }

    pub fn join_report(&self) -> Option<JoinReport> {
        lock(&self.join).clone()
    }

    pub fn join_complete(&self) -> bool {
        match lock(&self.join).as_ref() {
            Some(report) => self.join_degraded.load(Ordering::Relaxed) || report.peers.iter().all(|peer| peer.outcome == PeerConfirmOutcome::Confirmed),
            None => false,
        }
    }

    pub fn stale_rejections(&self) -> u64 {
        self.stale_rejections.load(Ordering::Relaxed)
    }

    pub fn last_refusal(&self) -> Option<RefusalCode> {
        *lock(&self.last_refusal)
    }

    fn note_epoch(&self, epoch: u64) -> Result<()> {
        let path = lock(&self.epoch_file);
        if epoch > self.epoch() {
            if let Some(path) = path.as_ref() {
                write_last_epoch(path, epoch).context("persist last hub epoch")?;
            }
            self.epoch.store(epoch, Ordering::Relaxed);
        }
        Ok(())
    }

    fn note_refusal(&self, code: RefusalCode) {
        *lock(&self.last_refusal) = Some(code);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn mirror_roster(state: &NodeState, entries: &[RosterEntry]) {
    let store = lock(&state.roster_store).clone();
    let Some(store) = store else {
        return;
    };
    for entry in entries {
        if let Err(error) = store.admit(entry) {
            error!(%error, node_id = %entry.node_id, "local roster store mirror failed");
        }
    }
}

const BACKOFF_MAX_SECS: u64 = 30;

const PRESSURE_REPORT_INTERVAL: Duration = Duration::from_secs(5);

pub(crate) fn backoff_delay(attempt: u32) -> Duration {
    let base_secs = 2u64.saturating_pow(attempt).min(BACKOFF_MAX_SECS);
    let base = Duration::from_secs(base_secs);
    let jitter_cap_ms = u32::try_from(base.as_millis() / 2).unwrap_or(u32::MAX);
    let mut jitter = [0u8; 4];
    rand_core::OsRng.fill_bytes(&mut jitter);
    let jitter_ms = u32::from_le_bytes(jitter) % jitter_cap_ms.saturating_add(1);
    base + Duration::from_millis(u64::from(jitter_ms))
}

const STEP_RESULT_CHANNEL: usize = 256;
const MAX_STEP_REDIVERIES: usize = 64;

pub async fn run(config: NodeClientConfig, state: Arc<NodeState>, outbox: Arc<Outbox>, mut outgoing: mpsc::Receiver<TelemetryBatch>, runner: StepRunner) {
    if let Some(storage_address) = config.storage_address.as_ref() {
        let push_outbox = Arc::clone(&outbox);
        let push_key = config.node_key.clone();
        let address = storage_address.clone();
        let weights = config.weights.clone();
        tokio::spawn(async move {
            Box::pin(storage::push_loop(&address, &push_key, push_outbox, weights)).await;
        });
    }
    let (dispatch_tx, mut dispatch_rx) = mpsc::unbounded_channel::<(StepDispatch, HubRecord)>();
    let (result_tx, _result_rx) = broadcast::channel::<StepResult>(STEP_RESULT_CHANNEL);
    let (fetch_tx, _fetch_rx) = broadcast::channel::<WeightFetchResult>(STEP_RESULT_CHANNEL);
    {
        let exec_outbox = Arc::clone(&outbox);
        let exec_result_tx = result_tx.clone();
        let weights = config.weights.clone();
        let storage_address = config.storage_address.clone();
        let node_key = config.node_key.clone();
        let authority_config = config.clone();
        tokio::spawn(async move {
            while let Some((dispatch, authority)) = dispatch_rx.recv().await {
                let result_tx = exec_result_tx.clone();
                let exec_outbox = Arc::clone(&exec_outbox);
                let runner = Arc::clone(&runner);
                let weights = weights.clone();
                let storage_address = storage_address.clone();
                let node_key = node_key.clone();
                let authority_config = authority_config.clone();
                let model = dispatch.model.clone();
                tokio::spawn(async move {
                    if let Err(error) = confirm_authority(&authority_config, &authority.address, authority.epoch, &authority.node_id).await {
                        error!(%error, "queued dispatch rejected: hub authority cannot be confirmed");
                        return;
                    }
                    if model.is_some() && (weights.is_none() || dispatch.source.as_ref().and_then(aankh_protocol::SourceSpec::content_id).is_none()) {
                        let result = StepResult {
                            run_id: dispatch.run_id,
                            step_id: dispatch.step_id,
                            attempt: dispatch.attempt,
                            dispatch_id: dispatch.dispatch_id,
                            output: None,
                            port: None,
                            error: Some("weight acquisition requires a cache and a valid content digest".to_owned()),
                            request: None,
                            outbox_id: 0,
                        };
                        publish_step_result(&exec_outbox, &result_tx, result).await;
                        return;
                    }
                    let ensure = match (&weights, model.as_deref()) {
                        (Some(cache), Some(model_name)) => {
                            let content_id = dispatch.source.as_ref().and_then(aankh_protocol::SourceSpec::content_id);
                            if let Some(content_id) = &content_id {
                                cache.pin(content_id);
                            }
                            let outcome = weights::ensure_weight(
                                cache,
                                Some(&exec_outbox),
                                storage_address.as_deref(),
                                &node_key,
                                dispatch.source.as_ref(),
                                model_name,
                            )
                            .await;
                            Some((Arc::clone(cache), model_name.to_owned(), content_id, outcome))
                        }
                        _ => None,
                    };
                    if let Some((cache, model_name, content_id, Err(error))) = ensure {
                        error!(%error, model = %model_name, "weight acquisition failed before step execution");
                        let result = StepResult {
                            run_id: dispatch.run_id,
                            step_id: dispatch.step_id,
                            attempt: dispatch.attempt,
                            dispatch_id: dispatch.dispatch_id,
                            output: None,
                            port: None,
                            error: Some(format!("weight acquisition failed: {error:#}")),
                            request: None,
                            outbox_id: 0,
                        };
                        if let Some(content_id) = content_id {
                            cache.unpin(&content_id);
                        }
                        publish_step_result(&exec_outbox, &result_tx, result).await;
                        return;
                    }
                    if let Err(error) = confirm_authority(&authority_config, &authority.address, authority.epoch, &authority.node_id).await {
                        if let Some((cache, _, Some(content_id), _)) = &ensure {
                            cache.unpin(content_id);
                        }
                        error!(%error, "dispatch rejected before execution: hub authority cannot be confirmed");
                        return;
                    }
                    let request = StepRequest {
                        prompt: dispatch.prompt,
                        context: dispatch.context,
                        model: dispatch.model,
                        engine: dispatch.engine,
                    };
                    let execution = runner(request).await;
                    let result = StepResult {
                        run_id: dispatch.run_id,
                        step_id: dispatch.step_id,
                        attempt: dispatch.attempt,
                        dispatch_id: dispatch.dispatch_id,
                        output: execution.output,
                        port: execution.port,
                        error: execution.error,
                        request: execution.request,
                        outbox_id: 0,
                    };
                    if let Some((cache, _, Some(content_id), _)) = ensure {
                        cache.unpin(&content_id);
                    }
                    publish_step_result(&exec_outbox, &result_tx, result).await;
                });
            }
        });
    }
    let mut hub_address = config.hub_address.clone();
    let mut attempt: u32 = 0;
    loop {
        if hub_address.is_empty() {
            let discovered = match discover_hub(&config).await {
                Ok(record) => record.filter(|record| !record.address.is_empty()),
                Err(err) => {
                    debug!(%err, "storage discovery found no hub yet");
                    None
                }
            };
            if let Some(record) = discovered {
                info!(hub = %record.address, epoch = record.epoch, "hub address from storage discovery");
                hub_address = record.address;
                attempt = 0;
                continue;
            }
            let delay = backoff_delay(attempt);
            attempt = attempt.saturating_add(1);
            tokio::time::sleep(delay).await;
            continue;
        }
        match session(
            &hub_address,
            &config,
            &state,
            &outbox,
            &mut outgoing,
            &dispatch_tx,
            SessionChannels {
                result_rx: result_tx.subscribe(),
                fetch_tx: fetch_tx.clone(),
                fetch_rx: fetch_tx.subscribe(),
            },
        )
        .await
        {
            Ok(SessionOutcome::Established | SessionOutcome::StaleAuthority) => attempt = 0,
            Ok(SessionOutcome::Refused(code)) => {
                state.note_refusal(code);
                if code == RefusalCode::NotAdmitted {
                    info!(hub = %hub_address, "not admitted — discovery-only; retrying");
                } else {
                    error!(hub = %hub_address, code = %code, "hub refused the node");
                }
            }
            Err(err) => error!(%err, hub = %hub_address, "hub wire session failed"),
        }
        if let Some(record) = discover_after_session(&config, &hub_address).await {
            info!(previous = %hub_address, hub = %record.address, epoch = record.epoch, "hub address from storage discovery");
            hub_address = record.address;
            attempt = 0;
        }
        let delay = backoff_delay(attempt);
        attempt = attempt.saturating_add(1);
        tokio::time::sleep(delay).await;
    }
}

pub async fn register(config: &NodeClientConfig, hub_address: &str) -> Result<(u64, usize)> {
    let (_, _, frame) = handshake(hub_address, config, tls::HANDSHAKE_TIMEOUT).await?;
    match frame.payload {
        Message::Welcome(Welcome { roster }) => Ok((frame.epoch, roster.len())),
        Message::Refused(refused) => anyhow::bail!("hub refused the manual join: {}", refused.code),
        other => anyhow::bail!("hub sent {other:?} instead of a welcome"),
    }
}

async fn discover_hub(config: &NodeClientConfig) -> Result<Option<HubRecord>> {
    match &config.storage_address {
        Some(storage_address) => storage::discover(storage_address, &config.node_key, storage::CLIENT_TIMEOUT).await,
        None => Ok(None),
    }
}

async fn discover_after_session(config: &NodeClientConfig, hub_address: &str) -> Option<HubRecord> {
    let record = match discover_hub(config).await {
        Ok(Some(record)) => record,
        Ok(None) => return None,
        Err(err) => {
            debug!(%err, "storage discovery failed after the hub session");
            return None;
        }
    };
    if record.address.is_empty() || record.address == hub_address {
        return None;
    }
    Some(record)
}

enum SessionOutcome {
    Established,
    StaleAuthority,
    Refused(RefusalCode),
}

struct SessionChannels {
    result_rx: broadcast::Receiver<StepResult>,
    fetch_tx: broadcast::Sender<WeightFetchResult>,
    fetch_rx: broadcast::Receiver<WeightFetchResult>,
}

async fn confirm_authority(config: &NodeClientConfig, hub_address: &str, epoch: u64, node_id: &str) -> Result<()> {
    let record = discover_hub(config).await?.context("current hub authority unavailable")?;
    anyhow::ensure!(
        record.address == hub_address && record.epoch == epoch && record.node_id == node_id,
        "hub authority does not match storage"
    );
    let address = tls::parse_address(hub_address)?;
    anyhow::ensure!(
        aankh_protocol::derive_node_id(&address.public_key) == node_id,
        "hub identity does not match its pinned key"
    );
    Ok(())
}

async fn handshake(hub_address: &str, config: &NodeClientConfig, timeout: Duration) -> Result<(tls::ClientStream, SeqState, Envelope)> {
    tokio::time::timeout(timeout, async {
        let mut ws = tls::connect(hub_address, None).await.context("dial hub")?;
        let node_id = config.node_key.node_id();
        let mut seq = SeqState::default();
        let mut hello = Hello {
            protocol_version: PROTOCOL_VERSION,
            node_id: node_id.clone(),
            public_key: config.node_key.public_hex(),
            name: config.name.clone(),
            tags: config.tags.clone(),
            viewer: false,
            signature: String::new(),
        };
        let hello_signature = config.node_key.sign(&hello_sign_bytes(&hello));
        hello.signature = aankh_protocol::hex::encode(&hello_signature.to_bytes());
        send_envelope(&mut ws, &envelope_for(0, &node_id, &mut seq, Message::Hello(hello))).await?;
        let challenge_frame = next_frame(&mut ws, &mut seq, "challenge").await?;
        let nonce = match challenge_frame.payload {
            Message::Challenge(challenge) => challenge.nonce,
            Message::Refused(_) => return Ok((ws, seq, challenge_frame)),
            other => anyhow::bail!("hub sent {other:?} instead of a challenge"),
        };
        let challenge_bytes = challenge_sign_bytes(&node_id, &nonce);
        let auth_signature = config.node_key.sign(&challenge_bytes);
        let auth = Message::Auth(Auth {
            signature: aankh_protocol::hex::encode(&auth_signature.to_bytes()),
        });
        send_envelope(&mut ws, &envelope_for(0, &node_id, &mut seq, auth)).await?;
        let welcome_frame = next_frame(&mut ws, &mut seq, "welcome").await?;
        Ok((ws, seq, welcome_frame))
    })
    .await
    .context("hub handshake timed out")?
}

async fn session(
    hub_address: &str,
    config: &NodeClientConfig,
    state: &NodeState,
    outbox: &Arc<Outbox>,
    outgoing: &mut mpsc::Receiver<TelemetryBatch>,
    dispatch_tx: &mpsc::UnboundedSender<(StepDispatch, HubRecord)>,
    channels: SessionChannels,
) -> Result<SessionOutcome> {
    let SessionChannels {
        mut result_rx,
        fetch_tx,
        mut fetch_rx,
    } = channels;
    let node_id = config.node_key.node_id();
    let (mut ws, mut seq, welcome_frame) = handshake(hub_address, config, tls::HANDSHAKE_TIMEOUT).await?;
    let hub_node_id = welcome_frame.node_id.clone();
    let (Welcome { roster }, welcome_epoch) = match (welcome_frame.payload, welcome_frame.epoch) {
        (Message::Welcome(welcome), epoch) => (welcome, epoch),
        (Message::Refused(refused), _) => return Ok(SessionOutcome::Refused(refused.code)),
        (other, _) => anyhow::bail!("hub sent {other:?} instead of a welcome"),
    };
    let known_epoch = state.epoch();
    if is_stale_epoch(welcome_epoch, known_epoch) || (known_epoch > 0 && is_implausible_epoch(welcome_epoch, known_epoch)) {
        state.stale_rejections.fetch_add(1, Ordering::Relaxed);
        error!(welcome_epoch, known_epoch, "stale or implausible hub epoch rejected");
        return Ok(SessionOutcome::StaleAuthority);
    }
    confirm_authority(config, hub_address, welcome_epoch, &hub_node_id).await?;
    state.note_epoch(welcome_epoch)?;
    let entries = roster.len();
    let join_targets: Vec<RosterEntry> = roster
        .iter()
        .filter(|entry| entry.node_id != node_id && entry.node_id != hub_node_id && entry.role == Role::Node)
        .cloned()
        .collect();
    mirror_roster(state, &roster);
    *lock(&state.roster) = roster;
    info!(hub = %hub_address, entries, epoch = welcome_epoch, "hub backbone established");
    let peers = peer::confirm_all(&join_targets, &config.node_key, config.name.as_deref(), &config.tags, tls::HANDSHAKE_TIMEOUT).await;
    let report = JoinReport {
        node_id: node_id.clone(),
        peers,
    };
    let confirmed = report.peers.iter().filter(|peer| peer.outcome == PeerConfirmOutcome::Confirmed).count();
    if confirmed == report.peers.len() {
        info!(confirmed, "join peer confirmation complete");
    } else {
        error!(confirmed, peers = report.peers.len(), "join peer confirmation incomplete");
    }
    *lock(&state.join) = Some(report.clone());
    if !report.peers.is_empty() {
        let envelope = envelope_for(welcome_epoch, &node_id, &mut seq, Message::JoinReport(report));
        send_envelope(&mut ws, &envelope).await?;
    }
    drain_step_results(&mut ws, welcome_epoch, &node_id, &mut seq, outbox).await?;
    let mut pressure_tick = tokio::time::interval(PRESSURE_REPORT_INTERVAL);
    pressure_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut authority_tick = tokio::time::interval(Duration::from_secs(1));
    authority_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            incoming = recv_envelope(&mut ws) => {
                let Some(frame) = incoming.context("read hub frame")? else {
                    return Ok(SessionOutcome::Established);
                };
                confirm_authority(config, hub_address, welcome_epoch, &hub_node_id).await?;
                if frame.node_id != hub_node_id || frame.epoch != welcome_epoch {
                    state.stale_rejections.fetch_add(1, Ordering::Relaxed);
                    return Ok(SessionOutcome::StaleAuthority);
                }
                if !seq.observe(frame.seq) {
                    continue;
                }
                match frame.payload {
                    Message::RosterUpdate(update) => {
                        apply_update(state, &update);
                        info!(added = update.added.len(), revoked = update.revoked.len(), "roster update applied");
                    }
                    Message::JoinRetry => {
                        let previous = lock(&state.join).clone();
                        let Some(previous) = previous else {
                            continue;
                        };
                        let targets: Vec<RosterEntry> = state
                            .roster()
                            .into_iter()
                            .filter(|entry| {
                                previous.peers.iter().any(|peer| {
                                    peer.node_id == entry.node_id && peer.outcome != PeerConfirmOutcome::Confirmed
                                })
                            })
                            .collect();
                        if targets.is_empty() {
                            continue;
                        }
                        info!(peers = targets.len(), "join retry re-confirming failed peers");
                        let retry = peer::confirm_all(&targets, &config.node_key, config.name.as_deref(), &config.tags, tls::HANDSHAKE_TIMEOUT).await;
                        let peers = previous
                            .peers
                            .into_iter()
                            .map(|peer| match retry.iter().find(|result| result.node_id == peer.node_id) {
                                Some(result) => result.clone(),
                                None => peer,
                            })
                            .collect();
                        let report = JoinReport { node_id: previous.node_id, peers };
                        let confirmed = report.peers.iter().filter(|peer| peer.outcome == PeerConfirmOutcome::Confirmed).count();
                        info!(confirmed, total = report.peers.len(), "join retry report refreshed");
                        let envelope = envelope_for(welcome_epoch, &node_id, &mut seq, Message::JoinReport(report.clone()));
                        *lock(&state.join) = Some(report);
                        send_envelope(&mut ws, &envelope).await?;
                    }
                    Message::JoinProceed => {
                        state.join_degraded.store(true, Ordering::Relaxed);
                        let failed = lock(&state.join)
                            .as_ref()
                            .map_or(0, |report| report.peers.iter().filter(|peer| peer.outcome != PeerConfirmOutcome::Confirmed).count());
                        info!(failed, "join proceeding degraded at operator direction");
                    }
                    Message::Ack(ack) => {
                        let kind = match ack.kind.as_str() {
                            "step" => KIND_STEP,
                            _ => KIND_TELEMETRY,
                        };
                        let removed = outbox.acknowledge(DEST_HUB, kind, ack.up_to)?;
                        tracing::debug!(removed, up_to = ack.up_to, kind = %ack.kind, "hub acked outbox rows");
                    }
                    Message::StepDispatch(dispatch) => {
                        let authority = HubRecord {
                            node_id: hub_node_id.clone(),
                            address: hub_address.to_owned(),
                            epoch: welcome_epoch,
                        };
                        if dispatch_tx.send((dispatch, authority)).is_err() {
                            error!("step dispatch executor gone; ending the session");
                            return Ok(SessionOutcome::Established);
                        }
                    }
                    Message::WeightFetch(fetch) => {
                        if let Some(cache) = &config.weights {
                            let cache = Arc::clone(cache);
                            let push_outbox = Arc::clone(outbox);
                            let fetch_key = config.node_key.clone();
                            let storage_address = config.storage_address.clone();
                            let fetch_tx = fetch_tx.clone();
                            tokio::spawn(async move {
                                let outcome =
                                    weights::ensure_weight(&cache, Some(&push_outbox), storage_address.as_deref(), &fetch_key, fetch.source.as_ref(), &fetch.model).await;
                                let result = match outcome {
                                    Ok(_) => WeightFetchResult {
                                        model: fetch.model,
                                        fetched: true,
                                        error: None,
                                    },
                                    Err(error) => WeightFetchResult {
                                        model: fetch.model,
                                        fetched: false,
                                        error: Some(format!("{error:#}")),
                                    },
                                };
                                if let Err(error) = fetch_tx.send(result) {
                                    debug!(%error, "no live session for the weight fetch result");
                                }
                            });
                        } else {
                            let result = WeightFetchResult {
                                model: fetch.model,
                                fetched: false,
                                error: Some("this node has no weight cache configured".to_owned()),
                            };
                            if let Err(error) = fetch_tx.send(result) {
                                debug!(%error, "no live session for the weight fetch result");
                            }
                        }
                    }
                    Message::WeightUse(use_request) => {
                        let message = Message::WeightUse(use_request);
                        match serde_json::to_string(&message) {
                            Ok(text) => {
                                if let Err(error) = outbox.push(DEST_STORAGE, KIND_WEIGHTS, text).and_then(|id| outbox.commit().map(|_| id)) {
                                    debug!(%error, "weight pin row not queued");
                                }
                            }
                            Err(error) => debug!(%error, "weight pin not serializable"),
                        }
                    }
                    Message::Refused(refused) => return Ok(SessionOutcome::Refused(refused.code)),
                    other => tracing::debug!(?other, "ignoring hub frame"),
                }
            }
            outbound = outgoing.recv() => {
                match outbound {
                    Some(batch) => {
                        confirm_authority(config, hub_address, welcome_epoch, &hub_node_id).await?;
                        let envelope = envelope_for(state.epoch(), &node_id, &mut seq, Message::TelemetryBatch(batch));
                        send_envelope(&mut ws, &envelope).await?;
                    }
                    None => return Ok(SessionOutcome::Established),
                }
            }
            result = result_rx.recv() => {
                match result {
                    Ok(result) => {
                        confirm_authority(config, hub_address, welcome_epoch, &hub_node_id).await?;
                        let envelope = envelope_for(state.epoch(), &node_id, &mut seq, Message::StepResult(result));
                        send_envelope(&mut ws, &envelope).await?;
                    },
                    Err(broadcast::error::RecvError::Lagged(count)) => {
                        tracing::debug!(count, "step result stream lagged; pending rows redeliver on the next session");
                    },
                    Err(broadcast::error::RecvError::Closed) => return Ok(SessionOutcome::Established),
                }
            }
            fetch_result = fetch_rx.recv() => {
                match fetch_result {
                    Ok(result) => {
                        confirm_authority(config, hub_address, welcome_epoch, &hub_node_id).await?;
                        let envelope = envelope_for(state.epoch(), &node_id, &mut seq, Message::WeightFetchResult(result));
                        send_envelope(&mut ws, &envelope).await?;
                    }
                    Err(broadcast::error::RecvError::Lagged(count)) => {
                        debug!(count, "weight fetch result stream lagged");
                    }
                    Err(broadcast::error::RecvError::Closed) => return Ok(SessionOutcome::Established),
                }
            }
            _ = authority_tick.tick() => {
                confirm_authority(config, hub_address, welcome_epoch, &hub_node_id).await?;
            }
            _ = pressure_tick.tick() => {
                if let Some(store) = &config.pressure {
                    confirm_authority(config, hub_address, welcome_epoch, &hub_node_id).await?;
                    if let Some(sample) = pressure_sample(store) {
                        let envelope = envelope_for(state.epoch(), &node_id, &mut seq, Message::StoragePressure(sample));
                        send_envelope(&mut ws, &envelope).await?;
                    } else {
                        debug!("storage pressure probe failed");
                    }
                }
            }
        }
    }
}

fn pressure_sample(store: &storage::StorageStore) -> Option<StoragePressure> {
    let free_bytes = store.disk_free().ok()?;
    let under_pressure = store.under_pressure().ok()?;
    Some(StoragePressure {
        free_bytes,
        threshold_bytes: store.pressure_threshold(),
        under_pressure,
    })
}

async fn drain_step_results<S>(ws: &mut WebSocketStream<S>, epoch: u64, node_id: &str, seq: &mut SeqState, outbox: &Outbox) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let pending = outbox.pending(DEST_HUB, KIND_STEP, MAX_STEP_REDIVERIES)?;
    for (id, payload) in pending {
        let mut result: StepResult = match serde_json::from_str(&payload) {
            Ok(result) => result,
            Err(error) => {
                error!(%error, id, "pending step result unparseable; dropping the row");
                outbox.acknowledge(DEST_HUB, KIND_STEP, id)?;
                continue;
            }
        };
        result.outbox_id = id;
        let envelope = envelope_for(epoch, node_id, seq, Message::StepResult(result));
        send_envelope(ws, &envelope).await?;
    }
    Ok(())
}

fn apply_update(state: &NodeState, update: &RosterUpdate) {
    let mut roster = lock(&state.roster);
    for entry in &update.added {
        match roster.iter_mut().find(|old| old.node_id == entry.node_id) {
            Some(slot) => *slot = entry.clone(),
            None => roster.push(entry.clone()),
        }
    }
    for node_id in &update.revoked {
        roster.retain(|entry| entry.node_id != *node_id);
    }
    drop(roster);
    mirror_roster(state, &update.added);
    let store = lock(&state.roster_store).clone();
    if let Some(store) = store {
        for node_id in &update.revoked {
            if let Err(error) = store.revoke(node_id) {
                error!(%error, node_id, "local roster store mirror failed");
            }
        }
    }
}

async fn publish_step_result(outbox: &Outbox, result_tx: &broadcast::Sender<StepResult>, mut result: StepResult) {
    match serde_json::to_string(&result) {
        Ok(text) => match outbox.push_reliable(DEST_HUB, KIND_STEP, text).await {
            Ok(id) => {
                result.outbox_id = id;
                if let Err(error) = result_tx.send(result) {
                    tracing::debug!(%error, "no live session for the step result; pending redelivery covers it");
                }
            }
            Err(error) => error!(%error, "step result not queued"),
        },
        Err(error) => error!(%error, "step result not serializable"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aankh_protocol::Challenge;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn handshake_times_out_while_waiting_for_challenge_or_welcome() -> Result<()> {
        for send_challenge in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let hub_key = NodeKey::generate();
            let address = tls::format_address(&listener.local_addr()?.to_string(), &hub_key.public_hex());
            let acceptor = tls::acceptor(&hub_key)?;
            let server = tokio::spawn(async move {
                let (stream, _) = listener.accept().await?;
                let mut ws = tls::accept(&acceptor, stream, None).await?;
                let mut seq = SeqState::default();
                next_frame(&mut ws, &mut seq, "hello").await?;
                if send_challenge {
                    let challenge = Message::Challenge(Challenge { nonce: "00".repeat(32) });
                    send_envelope(&mut ws, &envelope_for(1, &hub_key.node_id(), &mut seq, challenge)).await?;
                    next_frame(&mut ws, &mut seq, "auth").await?;
                }
                let _ = recv_envelope(&mut ws).await;
                Ok::<_, anyhow::Error>(())
            });
            let config = NodeClientConfig {
                hub_address: address.clone(),
                storage_address: None,
                node_key: NodeKey::generate(),
                name: None,
                tags: vec![],
                weights: None,
                pressure: None,
            };
            let result = handshake(&address, &config, Duration::from_millis(250)).await;
            anyhow::ensure!(
                result.is_err_and(|error| error.to_string().contains("timed out")),
                "handshake did not time out (send_challenge={send_challenge})"
            );
            server.await??;
        }
        Ok(())
    }
}
