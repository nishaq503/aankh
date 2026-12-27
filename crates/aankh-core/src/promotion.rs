use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use serde::Deserialize;
use serde::Serialize;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;
use tracing::debug;
use tracing::error;
use tracing::info;
use tracing::warn;

use crate::hub_state::HubSnapshot;
use crate::hub_state::HubState;
use crate::identity::NodeKey;
use crate::outbox::DEST_STORAGE;
use crate::outbox::KIND_PROVENANCE;
use crate::outbox::Outbox;
use crate::roster::RosterStore;
use crate::run::RunEngine;
use crate::run::RunEngineConfig;
use crate::wire;
use crate::wire::storage::CasOutcome;
use crate::wire::storage::ReplicateOutcome;
use crate::wire::tls;
use aankh_protocol::Auth;
use aankh_protocol::Hello;
use aankh_protocol::HubRecord;
use aankh_protocol::Message;
use aankh_protocol::PROTOCOL_VERSION;
use aankh_protocol::RefusalCode;
use aankh_protocol::SeqState;
use aankh_protocol::challenge_sign_bytes;
use aankh_protocol::hello_sign_bytes;

pub const REPLICATION_INTERVAL: Duration = Duration::from_secs(1);

const STORAGE_TIMEOUT: Duration = Duration::from_secs(2);
const HANDOFF_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HubClaim {
    pub node_id: String,
    pub address: String,
    pub epoch: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct LastEpoch {
    epoch: u64,
}

pub fn claim_path(data_dir: &Path) -> PathBuf {
    data_dir.join("hub-claim.json")
}

pub fn epoch_path(data_dir: &Path) -> PathBuf {
    data_dir.join("hub-epoch.json")
}

pub fn load_claim(data_dir: &Path) -> Result<Option<HubClaim>> {
    read_json_file(&claim_path(data_dir))
}

pub fn save_claim(data_dir: &Path, claim: &HubClaim) -> Result<()> {
    write_json_file(&claim_path(data_dir), claim)
}

pub fn clear_claim(data_dir: &Path) {
    match std::fs::remove_file(claim_path(data_dir)) {
        Ok(()) => info!("hub claim cleared"),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => warn!(%error, "hub claim could not be cleared"),
    }
}

pub fn read_last_epoch(path: &Path) -> Result<u64> {
    let stored: Option<LastEpoch> = read_json_file(path)?;
    Ok(stored.map_or(0, |stored| stored.epoch))
}

pub fn write_last_epoch(path: &Path, epoch: u64) -> Result<()> {
    write_json_file(path, &LastEpoch { epoch })
}

fn read_json_file<T: serde::de::DeserializeOwned>(path: &Path) -> Result<Option<T>> {
    match std::fs::read_to_string(path) {
        Ok(text) => Ok(Some(serde_json::from_str(&text).with_context(|| format!("parse {}", path.display()))?)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => anyhow::bail!("read {}: {error}", path.display()),
    }
}

fn write_json_file<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    let text = serde_json::to_string_pretty(value).with_context(|| format!("serialize {}", path.display()))?;
    std::fs::write(path, text).with_context(|| format!("write {}", path.display()))
}

fn is_wildcard_host(host: &str) -> bool {
    matches!(host, "" | "0.0.0.0" | "::" | "[::]")
}

pub fn wire_address_for(bind: &str, advertise: Option<&str>, public_key_hex: &str) -> Result<String> {
    let authority = if let Some(advertise) = advertise {
        advertise
    } else {
        let (host, _port) = bind.rsplit_once(':').context("hub bind must be host:port")?;
        ensure!(
            !is_wildcard_host(host),
            "hub bind {bind} is a wildcard; set [hub] advertise to the host:port other machines dial"
        );
        bind
    };
    Ok(tls::format_address(authority, public_key_hex))
}

pub fn local_wire_address_for(bind: &str, public_key_hex: &str) -> Result<String> {
    let (host, port) = bind.rsplit_once(':').context("hub bind must be host:port")?;
    let host = if is_wildcard_host(host) { "127.0.0.1" } else { host };
    Ok(tls::format_address(&format!("{host}:{port}"), public_key_hex))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandoffChannel {
    Direct,
    Storage,
    Outbox,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PromotionReport {
    pub channel: HandoffChannel,
    pub epoch: u64,
    pub record_published: bool,
}

pub struct PromoteRequest<'a> {
    pub old_hub: Option<&'a str>,
    pub storage: &'a str,
    pub hub_address: &'a str,
    pub data_dir: &'a Path,
    pub key: &'a NodeKey,
}

pub async fn promote(request: PromoteRequest<'_>) -> Result<PromotionReport> {
    let node_id = request.key.node_id();
    let (channel, epoch, snapshot_json) = acquire(request.old_hub, request.storage, request.data_dir, request.key).await?;
    let record = HubRecord {
        node_id: node_id.clone(),
        address: request.hub_address.to_owned(),
        epoch,
    };
    let base_epoch = epoch.saturating_sub(1);
    if let Some(snapshot_json) = snapshot_json.as_deref() {
        apply_snapshot(request.data_dir, snapshot_json)?;
    }
    let record_published = match wire::storage::cas_record(request.storage, request.key, base_epoch, &record, STORAGE_TIMEOUT).await {
        Ok(CasOutcome::Swapped(epoch)) => {
            info!(epoch, "current-hub record swapped at storage");
            true
        }
        Ok(CasOutcome::Conflict) => {
            anyhow::bail!("epoch conflict: epoch {base_epoch} is already held; another promotion won the arbitration");
        }
        Ok(CasOutcome::Refused(code)) => anyhow::bail!("storage refused the record swap: {code}"),
        Err(error) => {
            warn!(%error, "storage unreachable; the record publication defers to replication healing");
            false
        }
    };
    let claim = HubClaim {
        node_id,
        address: request.hub_address.to_owned(),
        epoch,
    };
    save_claim(request.data_dir, &claim)?;
    info!(channel = ?channel, epoch, record_published, "promotion swap complete");
    Ok(PromotionReport {
        channel,
        epoch,
        record_published,
    })
}

fn apply_snapshot(data_dir: &Path, snapshot_json: &str) -> Result<()> {
    let snapshot: HubSnapshot = serde_json::from_str(snapshot_json).context("parse the acquired hub snapshot")?;
    let hub_state = HubState::open(&crate::hub_state::db_path(data_dir)).context("open the local hub state db")?;
    hub_state.restore(&snapshot).context("restore the acquired hub state")?;
    let roster = RosterStore::open(&crate::roster::db_path(data_dir)).context("open the local roster db")?;
    roster.replace(&snapshot.registry).context("replace the local roster")
}

async fn acquire(old_hub: Option<&str>, storage: &str, data_dir: &Path, key: &NodeKey) -> Result<(HandoffChannel, u64, Option<String>)> {
    if let Some(hub_address) = old_hub {
        match handoff_from_hub(hub_address, key).await {
            Ok(Some((epoch, snapshot_json))) => {
                info!(hub = %hub_address, epoch, "direct handoff acquired");
                return Ok((HandoffChannel::Direct, epoch.saturating_add(1), Some(snapshot_json)));
            }
            Ok(None) => warn!(hub = %hub_address, "the old hub refused the handoff; falling back to storage"),
            Err(error) => warn!(%error, hub = %hub_address, "direct handoff failed; falling back to storage"),
        }
    }
    match wire::storage::fetch_state(storage, key, STORAGE_TIMEOUT).await {
        Ok(state) => {
            let epoch = state.record.map_or(wire::hub::INITIAL_EPOCH, |record| record.epoch.saturating_add(1));
            info!(epoch, has_snapshot = state.snapshot_json.is_some(), "storage fallback acquired");
            return Ok((HandoffChannel::Storage, epoch, state.snapshot_json));
        }
        Err(error) => warn!(%error, "storage fallback failed; the node-outbox last resort promotes from buffered state"),
    }
    let last_known = read_last_epoch(&epoch_path(data_dir))?;
    let epoch = last_known.saturating_add(1);
    info!(epoch, "promoting from the node-outbox last resort");
    Ok((HandoffChannel::Outbox, epoch, None))
}

async fn handoff_from_hub(hub_address: &str, key: &NodeKey) -> Result<Option<(u64, String)>> {
    match tokio::time::timeout(HANDOFF_TIMEOUT, handoff_inner(hub_address, key)).await {
        Ok(result) => result,
        Err(_) => anyhow::bail!("the direct handoff timed out after {HANDOFF_TIMEOUT:?}"),
    }
}

async fn handoff_inner(hub_address: &str, key: &NodeKey) -> Result<Option<(u64, String)>> {
    let mut ws = tls::connect(hub_address, None).await.context("dial the old hub")?;
    let node_id = key.node_id();
    let mut seq = SeqState::default();
    let mut hello = Hello {
        protocol_version: PROTOCOL_VERSION,
        node_id: node_id.clone(),
        public_key: key.public_hex(),
        name: None,
        tags: Vec::new(),
        viewer: false,
        signature: String::new(),
    };
    let hello_signature = key.sign(&hello_sign_bytes(&hello));
    hello.signature = aankh_protocol::hex::encode(&hello_signature.to_bytes());
    wire::send_envelope(&mut ws, &wire::envelope_for(0, &node_id, &mut seq, Message::Hello(hello))).await?;
    let challenge_frame = wire::next_frame(&mut ws, &mut seq, "challenge").await?;
    let nonce = match challenge_frame.payload {
        Message::Challenge(challenge) => challenge.nonce,
        Message::Refused(refused) => {
            info!(code = %refused.code, "the old hub refused the handoff session");
            return Ok(None);
        }
        other => anyhow::bail!("the old hub sent {other:?} instead of a challenge"),
    };
    let challenge_bytes = challenge_sign_bytes(&node_id, &nonce);
    let auth_signature = key.sign(&challenge_bytes);
    let auth = Message::Auth(Auth {
        signature: aankh_protocol::hex::encode(&auth_signature.to_bytes()),
    });
    wire::send_envelope(&mut ws, &wire::envelope_for(0, &node_id, &mut seq, auth)).await?;
    let welcome_frame = wire::next_frame(&mut ws, &mut seq, "welcome").await?;
    match welcome_frame.payload {
        Message::Welcome(_) => {}
        Message::Refused(refused) => {
            info!(code = %refused.code, "the old hub refused the handoff session");
            return Ok(None);
        }
        other => anyhow::bail!("the old hub sent {other:?} instead of a welcome"),
    }
    wire::send_envelope(&mut ws, &wire::envelope_for(0, &node_id, &mut seq, Message::HubHandoffRequest)).await?;
    let response = wire::next_frame(&mut ws, &mut seq, "hub handoff").await?;
    match response.payload {
        Message::HubHandoff(handoff) => Ok(Some((handoff.epoch, handoff.snapshot_json))),
        Message::Refused(refused) => {
            info!(code = %refused.code, "the old hub refused the handoff request");
            Ok(None)
        }
        other => anyhow::bail!("the old hub sent {other:?} instead of a handoff"),
    }
}

pub struct HubCapability {
    pub bind: String,
    pub hub_address: String,
    pub hub_state: Arc<HubState>,
    pub roster: Arc<RosterStore>,
    pub node_key: NodeKey,
    pub storage_address: String,
    pub data_dir: PathBuf,
    pub engine_config: RunEngineConfig,
    pub outbox: Arc<Outbox>,
}

struct Serving {
    epoch: u64,
    tasks: Vec<JoinHandle<()>>,
    shutdown_tx: watch::Sender<bool>,
}

impl HubCapability {
    pub async fn run(self) {
        let node_id = self.node_key.node_id();
        let mut serving: Option<Serving> = None;
        let mut tick = tokio::time::interval(REPLICATION_INTERVAL);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            let record = wire::storage::discover(&self.storage_address, &self.node_key, STORAGE_TIMEOUT).await;
            let claim = match load_claim(&self.data_dir) {
                Ok(claim) => claim,
                Err(error) => {
                    warn!(%error, "hub claim unreadable");
                    None
                }
            };
            let claim_epoch = claim.as_ref().filter(|claim| claim.node_id == node_id).map(|claim| claim.epoch);
            let serving_epoch = serving.as_ref().map(|serving| serving.epoch);
            let desired = match &record {
                Ok(Some(record)) if record.node_id == node_id => Some(record.epoch),
                Ok(Some(record)) => claim_epoch.filter(|epoch| *epoch > record.epoch),
                Ok(None) => claim_epoch,
                Err(error) => {
                    debug!(%error, "storage unreachable; hub authority arbitration degraded");
                    serving_epoch.or(claim_epoch)
                }
            };
            let restart = match (serving.as_ref(), desired) {
                (None, Some(epoch)) => Some(epoch),
                (Some(current), Some(epoch)) if current.epoch != epoch => Some(epoch),
                _ => None,
            };
            if serving.is_some() && (desired.is_none() || restart.is_some()) {
                let reason = if desired.is_none() {
                    "the current-hub record belongs to another node"
                } else {
                    "the hub epoch moved"
                };
                stop_serving(&mut serving, &self.data_dir, reason);
            }
            if let Some(epoch) = restart {
                match self.start_serving(epoch).await {
                    Ok(serving_state) => serving = Some(serving_state),
                    Err(error) => error!(%error, epoch, "hub capability failed to start serving"),
                }
            }
            let serving_epoch = serving.as_ref().map(|serving| serving.epoch);
            if let Some(epoch) = serving_epoch
                && self.replicate_once(epoch).await
            {
                stop_serving(&mut serving, &self.data_dir, "replication refused: stale authority");
            }
        }
    }

    async fn start_serving(&self, epoch: u64) -> Result<Serving> {
        let listener = TcpListener::bind(&self.bind).await.with_context(|| format!("bind hub wire {}", self.bind))?;
        let identity = wire::hub::HubIdentity {
            node_id: self.node_key.node_id(),
            epoch,
            key: self.node_key.clone(),
        };
        let (dispatch_tx, dispatch_rx) = mpsc::unbounded_channel();
        let (event_tx, event_rx) = mpsc::unbounded_channel();
        let (provenance_tx, provenance_rx) = mpsc::unbounded_channel::<Message>();
        let engine = Arc::new(
            RunEngine::new(Arc::clone(&self.hub_state), self.engine_config, dispatch_tx)
                .context("build the run engine")?
                .with_provenance(provenance_tx),
        );
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let mut tasks = Vec::new();
        tasks.push(tokio::spawn(engine.run(event_rx)));
        tasks.push(tokio::spawn(drain_provenance(provenance_rx, Arc::clone(&self.outbox))));
        let roster = Arc::clone(&self.roster);
        let hub_state = Arc::clone(&self.hub_state);
        tasks.push(tokio::spawn(async move {
            if let Err(error) = wire::hub::serve_with_listener(listener, roster, identity, hub_state, dispatch_rx, event_tx, shutdown_rx).await {
                error!(%error, "hub wire server stopped");
            }
        }));
        info!(epoch, bind = %self.bind, "hub capability serving");
        Ok(Serving { epoch, tasks, shutdown_tx })
    }

    async fn replicate_once(&self, epoch: u64) -> bool {
        let snapshot = match self.hub_state.snapshot() {
            Ok(snapshot) => snapshot,
            Err(error) => {
                error!(%error, "hub snapshot for replication failed");
                return false;
            }
        };
        let snapshot_json = match serde_json::to_string(&snapshot) {
            Ok(snapshot_json) => snapshot_json,
            Err(error) => {
                error!(%error, "hub snapshot not serializable");
                return false;
            }
        };
        match wire::storage::replicate(&self.storage_address, &self.node_key, epoch, &self.hub_address, &snapshot_json, STORAGE_TIMEOUT).await {
            Ok(ReplicateOutcome::Replicated(_)) => false,
            Ok(ReplicateOutcome::Refused(RefusalCode::StaleAuthority)) => {
                error!(epoch, "replication refused: a newer hub authority exists");
                true
            }
            Ok(ReplicateOutcome::Refused(code)) => {
                error!(%code, epoch, "storage refused replication");
                false
            }
            Err(error) => {
                debug!(%error, epoch, "storage unreachable; replication deferred");
                false
            }
        }
    }
}

async fn drain_provenance(mut provenance_rx: mpsc::UnboundedReceiver<Message>, outbox: Arc<Outbox>) {
    while let Some(message) = provenance_rx.recv().await {
        match serde_json::to_string(&message) {
            Ok(text) => {
                if let Err(error) = outbox.push(DEST_STORAGE, KIND_PROVENANCE, text).and_then(|id| outbox.commit().map(|_| id)) {
                    error!(%error, "provenance row not queued");
                }
            }
            Err(error) => error!(%error, "provenance message not serializable"),
        }
    }
}

fn stop_serving(serving: &mut Option<Serving>, data_dir: &Path, reason: &str) {
    let Some(current) = serving.take() else {
        return;
    };
    let _ = current.shutdown_tx.send(true);
    for task in current.tasks {
        task.abort();
    }
    clear_claim(data_dir);
    error!(epoch = current.epoch, reason, "hub capability demoted");
}
