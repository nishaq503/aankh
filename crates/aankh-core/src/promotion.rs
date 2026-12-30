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
    let address = tls::parse_address(request.hub_address).context("parse promoted hub address")?;
    ensure!(
        !address.authority.is_empty() && aankh_protocol::derive_node_id(&address.public_key) == node_id,
        "promoted hub address must pin the candidate key"
    );
    let (channel, epoch, snapshot_json) = acquire(request.old_hub, request.storage, request.key).await?;
    let record = HubRecord {
        node_id: node_id.clone(),
        address: request.hub_address.to_owned(),
        epoch,
    };
    let base_epoch = epoch.saturating_sub(1);
    let snapshot = snapshot_json.as_deref().map(stage_snapshot).transpose()?;
    let record_published = match wire::storage::cas_record(request.storage, request.key, base_epoch, &record, STORAGE_TIMEOUT).await {
        Ok(CasOutcome::Swapped(swapped_epoch)) => {
            ensure!(swapped_epoch == epoch, "storage confirmed a different hub epoch");
            info!(epoch, "current-hub record swapped at storage");
            true
        }
        Ok(CasOutcome::Conflict) => {
            anyhow::bail!("epoch conflict: epoch {base_epoch} is already held; another promotion won the arbitration");
        }
        Ok(CasOutcome::Refused(code)) => anyhow::bail!("storage refused the record swap: {code}"),
        Err(error) => return Err(error).context("current hub authority arbitration failed"),
    };
    confirm_record(request.storage, request.key, &record).await?;
    if let Some(snapshot) = snapshot.as_ref() {
        apply_snapshot(request.data_dir, snapshot)?;
    }
    confirm_record(request.storage, request.key, &record).await?;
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

async fn confirm_record(storage: &str, key: &NodeKey, expected: &HubRecord) -> Result<()> {
    let current = wire::storage::discover(storage, key, STORAGE_TIMEOUT)
        .await
        .context("confirm promoted hub authority")?;
    ensure!(current.as_ref() == Some(expected), "promoted hub authority changed or is unavailable");
    Ok(())
}

fn stage_snapshot(snapshot_json: &str) -> Result<HubSnapshot> {
    let snapshot: HubSnapshot = serde_json::from_str(snapshot_json).context("parse the acquired hub snapshot")?;
    let hub_state = HubState::open(Path::new(":memory:")).context("stage hub state")?;
    hub_state.restore(&snapshot).context("validate the acquired hub state")?;
    let roster = RosterStore::open(Path::new(":memory:")).context("stage roster")?;
    roster.replace(&snapshot.registry).context("validate the acquired roster")?;
    Ok(snapshot)
}

fn apply_snapshot(data_dir: &Path, snapshot: &HubSnapshot) -> Result<()> {
    let hub_state = HubState::open(&crate::hub_state::db_path(data_dir)).context("open the local hub state db")?;
    hub_state.restore(snapshot).context("restore the acquired hub state")?;
    let roster = RosterStore::open(&crate::roster::db_path(data_dir)).context("open the local roster db")?;
    roster.replace(&snapshot.registry).context("replace the local roster")
}

async fn acquire(old_hub: Option<&str>, storage: &str, key: &NodeKey) -> Result<(HandoffChannel, u64, Option<String>)> {
    if let Some(hub_address) = old_hub {
        let current = wire::storage::discover(storage, key, STORAGE_TIMEOUT)
            .await
            .context("confirm the old hub authority")?;
        let address = tls::parse_address(hub_address).context("parse the old hub address")?;
        if let Some(record) = current.filter(|record| record.address == hub_address && record.node_id == aankh_protocol::derive_node_id(&address.public_key)) {
            match handoff_from_hub(hub_address, key).await {
                Ok(Some((epoch, snapshot_json))) if epoch == record.epoch => {
                    info!(hub = %hub_address, epoch, "direct handoff acquired");
                    return Ok((HandoffChannel::Direct, epoch.saturating_add(1), Some(snapshot_json)));
                }
                Ok(Some(_)) => warn!(hub = %hub_address, "the old hub handoff epoch does not match storage"),
                Ok(None) => warn!(hub = %hub_address, "the old hub refused the handoff; falling back to storage"),
                Err(error) => warn!(%error, hub = %hub_address, "direct handoff failed; falling back to storage"),
            }
        } else {
            warn!(hub = %hub_address, "the old hub is not the current storage authority");
        }
    }
    let state = wire::storage::fetch_state(storage, key, STORAGE_TIMEOUT)
        .await
        .context("acquire hub state from storage")?;
    ensure!(
        state.record.is_some() == state.snapshot_json.is_some(),
        "current hub record and snapshot are incomplete"
    );
    let epoch = state.record.map_or(wire::hub::INITIAL_EPOCH, |record| record.epoch.saturating_add(1));
    info!(epoch, has_snapshot = state.snapshot_json.is_some(), "storage fallback acquired");
    Ok((HandoffChannel::Storage, epoch, state.snapshot_json))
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
    let hub_id = aankh_protocol::derive_node_id(&tls::parse_address(hub_address)?.public_key);
    ensure!(welcome_frame.node_id == hub_id, "the old hub welcome has a different identity");
    let welcome_epoch = welcome_frame.epoch;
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
    ensure!(
        response.node_id == hub_id && response.epoch == welcome_epoch,
        "the old hub handoff authority changed"
    );
    match response.payload {
        Message::HubHandoff(handoff) if handoff.epoch == welcome_epoch => Ok(Some((handoff.epoch, handoff.snapshot_json))),
        Message::HubHandoff(_) => anyhow::bail!("the old hub handoff epoch does not match its welcome"),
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
    serve_task: JoinHandle<()>,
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
            let desired = match (&record, claim.as_ref()) {
                (Ok(Some(record)), Some(claim))
                    if record.node_id == node_id
                        && record.address == self.hub_address
                        && claim.node_id == node_id
                        && claim.address == record.address
                        && claim.epoch == record.epoch =>
                {
                    Some(record.epoch)
                }
                (Err(error), _) => {
                    debug!(%error, "storage unreachable; hub authority cannot be confirmed");
                    None
                }
                _ => None,
            };
            let wire_exited_epoch = serving.as_ref().filter(|current| current.serve_task.is_finished()).map(|current| current.epoch);
            if let Some(epoch) = wire_exited_epoch {
                halt_serving(&mut serving);
                error!(epoch, "hub wire server task exited while serving");
                if desired.is_none() && matches!(record, Ok(Some(_))) {
                    clear_claim(&self.data_dir);
                }
            }
            let restart = match (serving.as_ref(), desired) {
                (None, Some(epoch)) => Some(epoch),
                (Some(current), Some(epoch)) if current.epoch != epoch => Some(epoch),
                _ => None,
            };
            if serving.is_some() && (desired.is_none() || restart.is_some()) {
                stop_serving(&mut serving, demotion_reason(&record, desired));
                if desired.is_none() && matches!(record, Ok(Some(_))) {
                    clear_claim(&self.data_dir);
                }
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
                stop_serving(&mut serving, "replication refused: stale authority");
                clear_claim(&self.data_dir);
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
        let (dispatch_tx, dispatch_rx) = mpsc::channel(128);
        let (event_tx, event_rx) = mpsc::channel(128);
        let (provenance_tx, provenance_rx) = mpsc::unbounded_channel::<Message>();
        let engine = Arc::new(
            RunEngine::new(Arc::clone(&self.hub_state), self.engine_config, dispatch_tx)
                .context("build the run engine")?
                .with_provenance(provenance_tx),
        );
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let tasks = vec![
            tokio::spawn(engine.run(event_rx)),
            tokio::spawn(drain_provenance(provenance_rx, Arc::clone(&self.outbox), epoch)),
        ];
        let roster = Arc::clone(&self.roster);
        let hub_state = Arc::clone(&self.hub_state);
        let serve_task = tokio::spawn(async move {
            if let Err(error) = wire::hub::serve_with_listener(listener, roster, identity, hub_state, dispatch_rx, event_tx, shutdown_rx).await {
                error!(%error, "hub wire server stopped");
            }
        });
        info!(epoch, bind = %self.bind, "hub capability serving");
        Ok(Serving {
            epoch,
            tasks,
            serve_task,
            shutdown_tx,
        })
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

async fn drain_provenance(mut provenance_rx: mpsc::UnboundedReceiver<Message>, outbox: Arc<Outbox>, epoch: u64) {
    while let Some(message) = provenance_rx.recv().await {
        match serde_json::to_string(&(epoch, message)) {
            Ok(text) => {
                if let Err(error) = outbox.push_reliable(DEST_STORAGE, KIND_PROVENANCE, text).await {
                    error!(%error, "provenance row not queued");
                }
            }
            Err(error) => error!(%error, "provenance message not serializable"),
        }
    }
}

fn demotion_reason(record: &Result<Option<HubRecord>>, desired: Option<u64>) -> &'static str {
    if desired.is_some() {
        return "the hub epoch moved";
    }
    match record {
        Err(_) => "storage authority cannot be confirmed",
        Ok(None) => "the current-hub record is gone",
        Ok(Some(_)) => "the current-hub record belongs to another node",
    }
}

fn halt_serving(serving: &mut Option<Serving>) -> Option<u64> {
    let current = serving.take()?;
    let _ = current.shutdown_tx.send(true);
    for task in current.tasks {
        task.abort();
    }
    current.serve_task.abort();
    Some(current.epoch)
}

fn stop_serving(serving: &mut Option<Serving>, reason: &str) {
    if let Some(epoch) = halt_serving(serving) {
        error!(epoch, reason, "hub capability demoted");
    }
}
