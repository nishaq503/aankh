use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use anyhow::Context;
use anyhow::Result;
use rand_core::RngCore;
use tokio::sync::mpsc;
use tracing::error;
use tracing::info;

use crate::identity::NodeKey;
use crate::outbox::DEST_HUB;
use crate::outbox::KIND_TELEMETRY;
use crate::outbox::Outbox;
use crate::wire::envelope_for;
use crate::wire::next_frame;
use crate::wire::recv_envelope;
use crate::wire::send_envelope;

use aankh_protocol::Auth;
use aankh_protocol::Hello;
use aankh_protocol::Message;
use aankh_protocol::PROTOCOL_VERSION;
use aankh_protocol::RefusalCode;
use aankh_protocol::RosterEntry;
use aankh_protocol::RosterUpdate;
use aankh_protocol::SeqState;
use aankh_protocol::TelemetryBatch;
use aankh_protocol::Welcome;
use aankh_protocol::challenge_sign_bytes;
use aankh_protocol::hello_sign_bytes;
use aankh_protocol::is_stale_epoch;

#[derive(Debug, Clone)]
pub struct NodeClientConfig {
    pub hub_address: String,
    pub node_key: NodeKey,
    pub name: Option<String>,
    pub tags: Vec<String>,
}

#[derive(Debug, Default)]
pub struct NodeState {
    epoch: AtomicU64,
    roster: Mutex<Vec<RosterEntry>>,
    stale_rejections: AtomicU64,
    last_refusal: Mutex<Option<RefusalCode>>,
}

impl NodeState {
    pub fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Relaxed)
    }

    pub fn roster(&self) -> Vec<RosterEntry> {
        lock(&self.roster).clone()
    }

    pub fn stale_rejections(&self) -> u64 {
        self.stale_rejections.load(Ordering::Relaxed)
    }

    pub fn last_refusal(&self) -> Option<RefusalCode> {
        *lock(&self.last_refusal)
    }

    fn note_epoch(&self, epoch: u64) {
        self.epoch.fetch_max(epoch, Ordering::Relaxed);
    }

    fn note_refusal(&self, code: RefusalCode) {
        *lock(&self.last_refusal) = Some(code);
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

const BACKOFF_MAX_SECS: u64 = 30;

fn backoff_delay(attempt: u32) -> Duration {
    let base_secs = 2u64.saturating_pow(attempt).min(BACKOFF_MAX_SECS);
    let base = Duration::from_secs(base_secs);
    let jitter_cap_ms = u32::try_from(base.as_millis() / 2).unwrap_or(u32::MAX);
    let mut jitter = [0u8; 4];
    rand_core::OsRng.fill_bytes(&mut jitter);
    let jitter_ms = u32::from_le_bytes(jitter) % jitter_cap_ms.saturating_add(1);
    base + Duration::from_millis(u64::from(jitter_ms))
}

pub async fn run(config: NodeClientConfig, state: Arc<NodeState>, outbox: Arc<Outbox>, mut outgoing: mpsc::Receiver<TelemetryBatch>) {
    let mut attempt: u32 = 0;
    loop {
        match session(&config, &state, &outbox, &mut outgoing).await {
            Ok(SessionOutcome::Established | SessionOutcome::StaleAuthority) => attempt = 0,
            Ok(SessionOutcome::Refused(code)) => {
                state.note_refusal(code);
                if code == RefusalCode::NotAdmitted {
                    info!(hub = %config.hub_address, "not admitted — discovery-only; retrying");
                } else {
                    error!(hub = %config.hub_address, code = %code, "hub refused the node");
                }
            }
            Err(err) => error!(%err, hub = %config.hub_address, "hub wire session failed"),
        }
        let delay = backoff_delay(attempt);
        attempt = attempt.saturating_add(1);
        tokio::time::sleep(delay).await;
    }
}

enum SessionOutcome {
    Established,
    StaleAuthority,
    Refused(RefusalCode),
}

async fn session(config: &NodeClientConfig, state: &NodeState, outbox: &Outbox, outgoing: &mut mpsc::Receiver<TelemetryBatch>) -> Result<SessionOutcome> {
    let (mut ws, _response) = tokio_tungstenite::connect_async::<&str>(&config.hub_address).await.context("dial hub")?;
    let node_id = config.node_key.node_id();
    let mut seq = SeqState::default();
    let mut hello = Hello {
        protocol_version: PROTOCOL_VERSION,
        node_id: node_id.clone(),
        public_key: config.node_key.public_hex(),
        name: config.name.clone(),
        tags: config.tags.clone(),
        signature: String::new(),
    };
    let hello_signature = config.node_key.sign(&hello_sign_bytes(&hello));
    hello.signature = aankh_protocol::hex::encode(&hello_signature.to_bytes());
    send_envelope(&mut ws, &envelope_for(0, &node_id, &mut seq, Message::Hello(hello))).await?;
    let challenge_frame = next_frame(&mut ws, &mut seq, "challenge").await?;
    let nonce = match challenge_frame.payload {
        Message::Challenge(challenge) => challenge.nonce,
        Message::Refused(refused) => return Ok(SessionOutcome::Refused(refused.code)),
        other => anyhow::bail!("hub sent {other:?} instead of a challenge"),
    };
    let challenge_bytes = challenge_sign_bytes(&node_id, &nonce);
    let auth_signature = config.node_key.sign(&challenge_bytes);
    let auth = Message::Auth(Auth {
        signature: aankh_protocol::hex::encode(&auth_signature.to_bytes()),
    });
    send_envelope(&mut ws, &envelope_for(0, &node_id, &mut seq, auth)).await?;
    let welcome_frame = next_frame(&mut ws, &mut seq, "welcome").await?;
    let (Welcome { roster }, welcome_epoch) = match (welcome_frame.payload, welcome_frame.epoch) {
        (Message::Welcome(welcome), epoch) => (welcome, epoch),
        (Message::Refused(refused), _) => return Ok(SessionOutcome::Refused(refused.code)),
        (other, _) => anyhow::bail!("hub sent {other:?} instead of a welcome"),
    };
    state.note_epoch(welcome_epoch);
    let entries = roster.len();
    *lock(&state.roster) = roster;
    info!(hub = %config.hub_address, entries, epoch = welcome_epoch, "hub backbone established");
    loop {
        tokio::select! {
            incoming = recv_envelope(&mut ws) => {
                let Some(frame) = incoming.context("read hub frame")? else {
                    return Ok(SessionOutcome::Established);
                };
                if is_stale_epoch(frame.epoch, state.epoch()) {
                    state.stale_rejections.fetch_add(1, Ordering::Relaxed);
                    error!(frame_epoch = frame.epoch, known_epoch = state.epoch(), "stale-epoch hub frame rejected; dropping the session");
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
                    Message::Ack(ack) => {
                        let removed = outbox.acknowledge(DEST_HUB, KIND_TELEMETRY, ack.up_to)?;
                        tracing::debug!(removed, up_to = ack.up_to, "telemetry acked by the hub");
                    }
                    Message::Refused(refused) => return Ok(SessionOutcome::Refused(refused.code)),
                    other => tracing::debug!(?other, "ignoring hub frame"),
                }
            }
            outbound = outgoing.recv() => {
                match outbound {
                    Some(batch) => {
                        let envelope = envelope_for(state.epoch(), &node_id, &mut seq, Message::TelemetryBatch(batch));
                        send_envelope(&mut ws, &envelope).await?;
                    }
                    None => return Ok(SessionOutcome::Established),
                }
            }
        }
    }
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
}
