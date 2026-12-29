pub mod cockpit;
pub mod telemetry;

use crate::cockpit::CockpitNodeStatus;
use crate::cockpit::CockpitSnapshot;
use crate::cockpit::CockpitTelemetry;
use crate::cockpit::HitlReframe;
use crate::cockpit::HitlReframed;
use crate::cockpit::HitlRejected;
use crate::cockpit::HitlResolve;
use crate::cockpit::HitlResolved;
use crate::cockpit::LabOutcome;
use crate::cockpit::LabSnapshot;
use crate::cockpit::LabUpdate;
use crate::cockpit::RunsSnapshot;
use serde::Deserialize;
use serde::Serialize;
use sha2::Digest;
use sha2::Sha256;

pub const PROTOCOL_VERSION: u32 = 1 << 16;

pub fn version_major(version: u32) -> u32 {
    version >> 16
}

pub const MAX_EPOCH_JUMP: u64 = 1024;

pub fn is_stale_epoch(envelope_epoch: u64, known_epoch: u64) -> bool {
    known_epoch > 0 && envelope_epoch < known_epoch
}

pub fn is_implausible_epoch(envelope_epoch: u64, known_epoch: u64) -> bool {
    envelope_epoch > known_epoch.saturating_add(MAX_EPOCH_JUMP)
}

#[derive(Debug, Default)]
pub struct SeqState {
    next_send: u64,
    high_water: u64,
}

impl SeqState {
    pub fn next_seq(&mut self) -> u64 {
        self.next_send += 1;
        self.next_send
    }

    pub fn ack(&self) -> Option<u64> {
        (self.high_water > 0).then_some(self.high_water)
    }

    pub fn observe(&mut self, seq: u64) -> bool {
        if seq <= self.high_water {
            return false;
        }
        self.high_water = seq;
        true
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Envelope {
    pub epoch: u64,
    pub node_id: String,
    pub seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ack: Option<u64>,
    pub payload: Message,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Message {
    Hello(Hello),
    Challenge(Challenge),
    Auth(Auth),
    Confirmed,
    Welcome(Welcome),
    RosterUpdate(RosterUpdate),
    JoinReport(JoinReport),
    JoinResolve(JoinResolve),
    JoinRetry,
    JoinProceed,
    Admit(Admit),
    Revoke(Revoke),
    Refused(Refused),
    TelemetryBatch(TelemetryBatch),
    Ack(Ack),
    StepDispatch(StepDispatch),
    StepResult(StepResult),
    HubHandoffRequest,
    HubHandoff(HubHandoff),
    HubReplicate(HubReplicate),
    HubReplicated(HubReplicated),
    HubDiscover,
    HubCurrentHub(HubCurrentHub),
    HubStateRequest,
    HubStateSnapshot(HubStateSnapshot),
    HubRecordCas(HubRecordCas),
    HubRecordSwapped(HubRecordSwapped),
    WeightFetch(WeightFetch),
    WeightFetchResult(WeightFetchResult),
    WeightGet(WeightGet),
    WeightData(WeightData),
    WeightPut(WeightPut),
    WeightUse(WeightUse),
    Stored(Stored),
    RunProvenance(RunProvenance),
    RunTranscript(RunTranscript),
    RunArtifact(RunArtifact),
    CockpitRequest,
    CockpitSnapshot(CockpitSnapshot),
    CockpitTelemetry(CockpitTelemetry),
    CockpitNodeStatus(CockpitNodeStatus),
    WorkflowSubmit(WorkflowSubmit),
    WorkflowStored(WorkflowStored),
    WorkflowRejected(WorkflowRejected),
    RunsRequest,
    RunsSnapshot(RunsSnapshot),
    HitlResolve(HitlResolve),
    HitlReframe(HitlReframe),
    HitlResolved(HitlResolved),
    HitlReframed(HitlReframed),
    HitlRejected(HitlRejected),
    LabRequest,
    LabSnapshot(LabSnapshot),
    LabUpdate(LabUpdate),
    LabOutcome(LabOutcome),
    RosterAck(RosterAck),
    StoragePressure(StoragePressure),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Hello {
    pub protocol_version: u32,
    pub node_id: String,
    pub public_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub viewer: bool,
    pub signature: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Challenge {
    pub nonce: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Auth {
    pub signature: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Welcome {
    pub roster: Vec<RosterEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RosterUpdate {
    pub added: Vec<RosterEntry>,
    pub revoked: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RosterEntry {
    pub node_id: String,
    pub public_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    pub role: Role,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Node,
    Operator,
}

impl Role {
    pub fn as_str(self) -> &'static str {
        match self {
            Role::Node => "node",
            Role::Operator => "operator",
        }
    }

    pub fn parse(text: &str) -> Self {
        if text == "operator" { Role::Operator } else { Role::Node }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Admit {
    pub public_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    pub role: Role,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Revoke {
    pub node_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Refused {
    pub code: RefusalCode,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RosterAck {
    pub outcome: RosterOutcome,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RosterOutcome {
    Admitted(String),
    Revoked(String),
    Refused(RefusalCode),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinReport {
    pub node_id: String,
    pub peers: Vec<PeerConfirmStatus>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerConfirmStatus {
    pub node_id: String,
    pub outcome: PeerConfirmOutcome,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PeerConfirmOutcome {
    Confirmed,
    Unreachable,
    Refused(RefusalCode),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinResolve {
    pub node_id: String,
    pub action: JoinAction,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JoinAction {
    Retry,
    ProceedDegraded,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoragePressure {
    pub free_bytes: u64,
    pub threshold_bytes: u64,
    pub under_pressure: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowSubmit {
    pub name: String,
    pub definition: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowStored {
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowRejected {
    pub name: String,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HubRecord {
    pub node_id: String,
    pub address: String,
    pub epoch: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HubHandoff {
    pub epoch: u64,
    pub snapshot_json: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HubReplicate {
    pub epoch: u64,
    pub address: String,
    pub snapshot_json: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HubReplicated {
    pub epoch: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HubCurrentHub {
    pub record: Option<HubRecord>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HubStateSnapshot {
    pub record: Option<HubRecord>,
    pub snapshot_json: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HubRecordCas {
    pub base_epoch: u64,
    pub record: HubRecord,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HubRecordSwapped {
    pub epoch: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceSpec {
    pub registry: String,
    pub repo: String,
    pub sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tag: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quant: Option<String>,
}

impl SourceSpec {
    pub fn content_id(&self) -> Option<String> {
        if self.sha256.len() != 64 || !self.sha256.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)) {
            return None;
        }
        Some(format!("sha256:{}", self.sha256))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WeightFetch {
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<SourceSpec>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WeightFetchResult {
    pub model: String,
    pub fetched: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WeightGet {
    pub model: String,
    #[serde(default)]
    pub offset: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WeightData {
    pub model: String,
    pub bytes: String,
    pub size_bytes: u64,
    #[serde(default)]
    pub done: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WeightPut {
    pub model: String,
    pub bytes: String,
    pub size_bytes: u64,
    pub seq: u32,
    pub chunks: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WeightUse {
    pub model: String,
    pub in_use: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stored {
    pub kind: String,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProvenanceEvent {
    pub at_ms: u64,
    pub kind: String,
    pub detail: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunProvenance {
    pub run_id: String,
    pub events: Vec<ProvenanceEvent>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunTranscript {
    pub run_id: String,
    pub step_id: String,
    pub attempt: u32,
    pub content: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunArtifact {
    pub run_id: String,
    pub path: String,
    pub bytes: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TelemetrySample {
    pub seq: u64,
    pub payload: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TelemetryBatch {
    pub samples: Vec<TelemetrySample>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ack {
    pub up_to: u64,
    #[serde(default = "default_ack_kind")]
    pub kind: String,
}

fn default_ack_kind() -> String {
    "telemetry".to_owned()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepDispatch {
    pub run_id: String,
    pub step_id: String,
    pub attempt: u32,
    pub dispatch_id: String,
    pub prompt: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<SourceSpec>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepResult {
    pub run_id: String,
    pub step_id: String,
    pub attempt: u32,
    pub dispatch_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request: Option<String>,
    #[serde(default)]
    pub outbox_id: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RefusalCode {
    VersionMismatch,
    Malformed,
    NotAdmitted,
    KeyMismatch,
    BadSignature,
    AuthFailed,
    NotAuthorized,
    UnknownNode,
    BadAdmission,
    Revoked,
    ProtocolViolation,
    StaleAuthority,
    WeightNotFound,
}

impl std::fmt::Display for RefusalCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let description = match self {
            Self::VersionMismatch => "version mismatch",
            Self::Malformed => "malformed key or signature",
            Self::NotAdmitted => "node not admitted",
            Self::KeyMismatch => "key does not pair with node_id",
            Self::BadSignature => "hello signature invalid",
            Self::AuthFailed => "challenge response invalid",
            Self::NotAuthorized => "not authorized for admin operations",
            Self::UnknownNode => "node_id not in roster",
            Self::BadAdmission => "admission could not be stored",
            Self::Revoked => "node revoked",
            Self::ProtocolViolation => "protocol violation",
            Self::StaleAuthority => "stale hub authority; superseded by a newer epoch",
            Self::WeightNotFound => "weight not found in the storage cache",
        };
        f.write_str(description)
    }
}

const HELLO_DOMAIN: &[u8] = b"aankh/hello/v1";
const CHALLENGE_DOMAIN: &[u8] = b"aankh/challenge/v1";

fn push_prefixed(out: &mut Vec<u8>, part: &[u8]) {
    let len = u32::try_from(part.len()).unwrap_or(u32::MAX);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(part);
}

pub fn hello_sign_bytes(hello: &Hello) -> Vec<u8> {
    let mut out = Vec::new();
    push_prefixed(&mut out, HELLO_DOMAIN);
    out.extend_from_slice(&hello.protocol_version.to_be_bytes());
    push_prefixed(&mut out, hello.node_id.as_bytes());
    push_prefixed(&mut out, hello.public_key.as_bytes());
    match &hello.name {
        Some(name) => {
            out.push(1);
            push_prefixed(&mut out, name.as_bytes());
        }
        None => out.push(0),
    }
    for tag in &hello.tags {
        push_prefixed(&mut out, tag.as_bytes());
    }
    out.push(u8::from(hello.viewer));
    out
}

pub fn challenge_sign_bytes(node_id: &str, nonce: &str) -> Vec<u8> {
    let mut out = Vec::new();
    push_prefixed(&mut out, CHALLENGE_DOMAIN);
    push_prefixed(&mut out, node_id.as_bytes());
    push_prefixed(&mut out, nonce.as_bytes());
    out
}

pub const PUBLIC_KEY_BYTES: usize = 32;
pub const NODE_ID_BYTES: usize = 16;

pub fn derive_node_id(public_key: &[u8; PUBLIC_KEY_BYTES]) -> String {
    let digest = Sha256::digest(public_key);
    hex::encode(&digest[..NODE_ID_BYTES])
}

pub mod hex {
    use thiserror::Error;

    #[derive(Debug, Clone, PartialEq, Eq, Error)]
    pub enum HexError {
        #[error("hex string has odd length {0}")]
        OddLength(usize),
        #[error("invalid hex character {char:?} at index {index}")]
        InvalidChar { char: char, index: usize },
    }

    pub fn encode(bytes: &[u8]) -> String {
        use std::fmt::Write;
        let mut out = String::with_capacity(bytes.len() * 2);
        for byte in bytes {
            let _ = write!(out, "{byte:02x}");
        }
        out
    }

    pub fn decode(text: &str) -> Result<Vec<u8>, HexError> {
        if !text.len().is_multiple_of(2) {
            return Err(HexError::OddLength(text.len()));
        }
        let bytes = text.as_bytes();
        let mut out = Vec::with_capacity(bytes.len() / 2);
        for (index, pair) in bytes.chunks(2).enumerate() {
            let high = hex_value(pair[0], index * 2)?;
            let low = hex_value(pair[1], index * 2 + 1)?;
            out.push((high << 4) | low);
        }
        Ok(out)
    }

    fn hex_value(byte: u8, index: usize) -> Result<u8, HexError> {
        match byte {
            b'0'..=b'9' => Ok(byte - b'0'),
            b'a'..=b'f' => Ok(byte - b'a' + 10),
            b'A'..=b'F' => Ok(byte - b'A' + 10),
            _ => Err(HexError::InvalidChar { char: char::from(byte), index }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cockpit::DecisionSnapshot;
    use crate::cockpit::ExchangeSnapshot;
    use crate::cockpit::LoopBudget;
    use crate::cockpit::RunSnapshot;
    use crate::cockpit::StepSnapshot;

    fn sample_hello() -> Hello {
        Hello {
            protocol_version: PROTOCOL_VERSION,
            node_id: "node-1".to_owned(),
            public_key: "ab".repeat(32),
            name: Some("rig-1".to_owned()),
            tags: vec!["gpu".to_owned(), "cuda".to_owned()],
            viewer: false,
            signature: String::new(),
        }
    }

    #[test]
    fn envelope_roundtrips_and_ignores_unknown_fields() {
        let envelope = Envelope {
            epoch: 3,
            node_id: "abc".to_owned(),
            seq: 7,
            ack: Some(2),
            payload: Message::Challenge(Challenge { nonce: "ff".to_owned() }),
        };
        let json = serde_json::to_string(&envelope);
        assert!(json.is_ok(), "{json:?}");
        let json = json.unwrap_or_default();
        let with_extra = json.replace("\"seq\":7", "\"seq\":7,\"future_field\":42");
        let parsed: Result<Envelope, _> = serde_json::from_str(&with_extra);
        assert!(parsed.is_ok(), "{parsed:?}");
        let Ok(parsed) = parsed else { return };
        assert_eq!(parsed, envelope);
    }

    #[test]
    fn ack_is_omitted_when_none() {
        let envelope = Envelope {
            epoch: 1,
            node_id: "n".to_owned(),
            seq: 1,
            ack: None,
            payload: Message::Refused(Refused {
                code: RefusalCode::NotAdmitted,
            }),
        };
        let json = serde_json::to_string(&envelope);
        assert!(json.is_ok(), "{json:?}");
        assert!(!json.unwrap_or_default().contains("ack"));
    }

    #[test]
    fn refusal_codes_serialize_snake_case() {
        let json = serde_json::to_string(&RefusalCode::VersionMismatch);
        assert_eq!(json.ok().as_deref(), Some("\"version_mismatch\""));
        assert_eq!(RefusalCode::ProtocolViolation.to_string(), "protocol violation");
    }

    #[test]
    fn workflow_messages_round_trip_as_snake_case() {
        let submitted = Message::WorkflowSubmit(WorkflowSubmit {
            name: "m6-demo".to_owned(),
            definition: "{\"step\":[],\"edge\":[]}".to_owned(),
        });
        let json = serde_json::to_string(&submitted);
        assert!(json.is_ok(), "{json:?}");
        let text = json.unwrap_or_default();
        assert!(text.contains("\"workflow_submit\""), "{text}");
        let parsed: Result<Message, _> = serde_json::from_str(&text);
        assert_eq!(parsed.ok().as_ref(), Some(&submitted));
        let replies = [
            Message::WorkflowStored(WorkflowStored { name: "m6-demo".to_owned() }),
            Message::WorkflowRejected(WorkflowRejected {
                name: "m6-demo".to_owned(),
                reason: "step a prompt is empty".to_owned(),
            }),
        ];
        for reply in replies {
            let json = serde_json::to_string(&reply);
            assert!(json.is_ok(), "{json:?}");
            let parsed: Result<Message, _> = serde_json::from_str(&json.unwrap_or_default());
            assert_eq!(parsed.ok().as_ref(), Some(&reply));
        }
    }

    #[test]
    fn unknown_message_variant_is_rejected() {
        let json = r#"{"epoch":1,"node_id":"n","seq":1,"payload":{"type":"quantum_flux"}}"#;
        let parsed: Result<Envelope, _> = serde_json::from_str(json);
        assert!(parsed.is_err());
    }

    #[test]
    fn hello_sign_bytes_is_deterministic_and_binds_fields() {
        let hello = sample_hello();
        assert_eq!(hello_sign_bytes(&hello), hello_sign_bytes(&sample_hello()));
        let mut renamed = sample_hello();
        renamed.name = Some("other".to_owned());
        assert_ne!(hello_sign_bytes(&hello), hello_sign_bytes(&renamed));
        let mut reordered = sample_hello();
        reordered.tags = vec!["cuda".to_owned(), "gpu".to_owned()];
        assert_ne!(hello_sign_bytes(&hello), hello_sign_bytes(&reordered));
        let mut signed = sample_hello();
        signed.signature = "deadbeef".to_owned();
        assert_eq!(hello_sign_bytes(&hello), hello_sign_bytes(&signed));
        let mut flagged = sample_hello();
        flagged.viewer = true;
        assert_ne!(hello_sign_bytes(&hello), hello_sign_bytes(&flagged));
    }

    #[test]
    fn derive_node_id_is_the_sha256_prefix_of_the_public_key() {
        let key = b"aankh-test-key-vector-0000000001";
        assert_eq!(derive_node_id(key), "8d191120f0ab09ee46e1d09775bca955");
    }

    #[test]
    fn cockpit_messages_roundtrip_and_tag_snake_case() {
        let envelope = Envelope {
            epoch: 1,
            node_id: "n".to_owned(),
            seq: 1,
            ack: None,
            payload: Message::CockpitRequest,
        };
        let json = serde_json::to_string(&envelope);
        assert!(json.is_ok(), "{json:?}");
        let json = json.unwrap_or_default();
        assert!(json.contains("\"cockpit_request\""), "{json}");
        let parsed: Result<Envelope, _> = serde_json::from_str(&json);
        assert!(parsed.is_ok());

        let snapshot = CockpitSnapshot {
            hub_node_id: "hub".to_owned(),
            nodes: vec![],
            high_water: vec![],
            series: vec![],
            storage: None,
        };
        let json = serde_json::to_string(&Message::CockpitSnapshot(snapshot));
        assert!(json.is_ok(), "{json:?}");
        let parsed: Result<Message, _> = serde_json::from_str(&json.unwrap_or_default());
        assert!(parsed.is_ok());
    }

    #[test]
    fn challenge_sign_bytes_binds_node_and_nonce() {
        assert_eq!(challenge_sign_bytes("n1", "nonce"), challenge_sign_bytes("n1", "nonce"));
        assert_ne!(challenge_sign_bytes("n1", "nonce"), challenge_sign_bytes("n2", "nonce"));
        assert_ne!(challenge_sign_bytes("n1", "nonce"), challenge_sign_bytes("n1", "other"));
    }

    #[test]
    fn version_gate_reads_major_only() {
        assert_eq!(version_major(PROTOCOL_VERSION), 1);
        assert_eq!(version_major(1), 0);
        assert_eq!(version_major((2 << 16) | 5), 2);
    }

    #[test]
    fn stale_epoch_needs_a_known_epoch() {
        assert!(!is_stale_epoch(0, 0));
        assert!(is_stale_epoch(2, 5));
        assert!(!is_stale_epoch(5, 5));
        assert!(!is_stale_epoch(6, 5));
    }

    #[test]
    fn seq_state_tracks_counter_and_duplicates() {
        let mut seq = SeqState::default();
        assert_eq!(seq.ack(), None);
        assert!(seq.observe(1));
        assert!(!seq.observe(1), "duplicate seq");
        assert!(seq.observe(3));
        assert!(!seq.observe(2), "old seq");
        assert_eq!(seq.ack(), Some(3));
        assert_eq!(seq.next_seq(), 1);
        assert_eq!(seq.next_seq(), 2);
    }

    #[test]
    fn message_variants_roundtrip_through_envelope() {
        let envelopes = vec![
            Envelope {
                epoch: 1,
                node_id: "n".to_owned(),
                seq: 1,
                ack: None,
                payload: Message::Welcome(Welcome {
                    roster: vec![RosterEntry {
                        node_id: "hub".to_owned(),
                        public_key: "cd".repeat(32),
                        name: Some("hub-rig".to_owned()),
                        tags: vec![],
                        role: Role::Operator,
                        address: None,
                    }],
                }),
            },
            Envelope {
                epoch: 2,
                node_id: "n".to_owned(),
                seq: 2,
                ack: Some(1),
                payload: Message::Revoke(Revoke { node_id: "x".to_owned() }),
            },
            Envelope {
                epoch: 3,
                node_id: "joiner".to_owned(),
                seq: 1,
                ack: None,
                payload: Message::JoinReport(JoinReport {
                    node_id: "joiner".to_owned(),
                    peers: vec![
                        PeerConfirmStatus {
                            node_id: "peer-a".to_owned(),
                            outcome: PeerConfirmOutcome::Confirmed,
                        },
                        PeerConfirmStatus {
                            node_id: "peer-b".to_owned(),
                            outcome: PeerConfirmOutcome::Unreachable,
                        },
                        PeerConfirmStatus {
                            node_id: "peer-c".to_owned(),
                            outcome: PeerConfirmOutcome::Refused(RefusalCode::NotAdmitted),
                        },
                    ],
                }),
            },
            Envelope {
                epoch: 4,
                node_id: "cockpit".to_owned(),
                seq: 2,
                ack: None,
                payload: Message::JoinResolve(JoinResolve {
                    node_id: "joiner".to_owned(),
                    action: JoinAction::ProceedDegraded,
                }),
            },
            Envelope {
                epoch: 4,
                node_id: "hub".to_owned(),
                seq: 3,
                ack: None,
                payload: Message::JoinRetry,
            },
        ];
        for envelope in envelopes {
            let text = serde_json::to_string(&envelope);
            assert!(text.is_ok(), "{text:?}");
            let parsed: Result<Envelope, _> = serde_json::from_str(&text.unwrap_or_default());
            assert!(parsed.is_ok(), "{parsed:?}");
            let Ok(parsed) = parsed else { return };
            assert_eq!(parsed, envelope);
        }
    }

    #[test]
    fn peer_confirm_outcome_wire_shape_is_snake_case() {
        let outcomes = [
            (PeerConfirmOutcome::Confirmed, "\"confirmed\""),
            (PeerConfirmOutcome::Unreachable, "\"unreachable\""),
            (PeerConfirmOutcome::Refused(RefusalCode::NotAdmitted), "{\"refused\":\"not_admitted\"}"),
        ];
        for (outcome, expected) in outcomes {
            let text = serde_json::to_string(&outcome);
            assert!(text.is_ok(), "{text:?}");
            assert_eq!(text.unwrap_or_default(), expected);
            let parsed: Result<PeerConfirmOutcome, _> = serde_json::from_str(expected);
            assert_eq!(parsed.ok(), Some(outcome));
        }
        let report: Result<JoinReport, _> = serde_json::from_str(r#"{"node_id":"joiner","peers":[{"node_id":"peer-a","outcome":{"refused":"not_admitted"}}]}"#);
        assert_eq!(
            report.ok(),
            Some(JoinReport {
                node_id: "joiner".to_owned(),
                peers: vec![PeerConfirmStatus {
                    node_id: "peer-a".to_owned(),
                    outcome: PeerConfirmOutcome::Refused(RefusalCode::NotAdmitted),
                }],
            })
        );
    }

    #[test]
    fn telemetry_batch_and_ack_roundtrip_through_envelope() {
        let batch = Message::TelemetryBatch(TelemetryBatch {
            samples: vec![TelemetrySample {
                seq: 7,
                payload: "{\"taken_at_ms\":1}".to_owned(),
            }],
        });
        let envelope = Envelope {
            epoch: 2,
            node_id: "n".to_owned(),
            seq: 3,
            ack: None,
            payload: batch,
        };
        let text = serde_json::to_string(&envelope);
        assert!(text.is_ok(), "{text:?}");
        let parsed: Result<Envelope, _> = serde_json::from_str(&text.unwrap_or_default());
        assert_eq!(parsed.ok(), Some(envelope));
        let ack = Envelope {
            epoch: 2,
            node_id: "h".to_owned(),
            seq: 4,
            ack: Some(3),
            payload: Message::Ack(Ack {
                up_to: 7,
                kind: "telemetry".to_owned(),
            }),
        };
        let text = serde_json::to_string(&ack);
        assert!(text.is_ok(), "{text:?}");
        let parsed: Result<Envelope, _> = serde_json::from_str(&text.unwrap_or_default());
        assert_eq!(parsed.ok(), Some(ack));
    }

    #[test]
    fn promotion_messages_roundtrip() {
        let record = HubRecord {
            node_id: "node-1".to_owned(),
            address: "ws://127.0.0.1:8420".to_owned(),
            epoch: 2,
        };
        let messages = vec![
            Message::HubHandoffRequest,
            Message::HubHandoff(HubHandoff {
                epoch: 1,
                snapshot_json: "{\"registry\":[]}".to_owned(),
            }),
            Message::HubReplicate(HubReplicate {
                epoch: 2,
                address: "ws://127.0.0.1:8420".to_owned(),
                snapshot_json: "{\"registry\":[]}".to_owned(),
            }),
            Message::HubReplicated(HubReplicated { epoch: 2 }),
            Message::HubDiscover,
            Message::HubCurrentHub(HubCurrentHub { record: Some(record.clone()) }),
            Message::HubStateRequest,
            Message::HubStateSnapshot(HubStateSnapshot {
                record: None,
                snapshot_json: None,
            }),
            Message::HubRecordCas(HubRecordCas {
                base_epoch: 1,
                record: record.clone(),
            }),
            Message::HubRecordSwapped(HubRecordSwapped { epoch: 2 }),
            Message::WeightFetch(WeightFetch {
                model: "m".to_owned(),
                source: Some(SourceSpec {
                    registry: "http://reg".to_owned(),
                    repo: "org/model".to_owned(),
                    sha256: "a".repeat(64),
                    tag: Some("v1".to_owned()),
                    quant: None,
                }),
            }),
            Message::WeightFetchResult(WeightFetchResult {
                model: "m".to_owned(),
                fetched: true,
                error: None,
            }),
            Message::WeightGet(WeightGet {
                model: "m".to_owned(),
                offset: 0,
            }),
            Message::WeightData(WeightData {
                model: "m".to_owned(),
                bytes: "00ff".to_owned(),
                size_bytes: 2,
                done: true,
            }),
            Message::WeightPut(WeightPut {
                model: "m".to_owned(),
                bytes: "00ff".to_owned(),
                size_bytes: 2,
                seq: 0,
                chunks: 1,
            }),
            Message::WeightUse(WeightUse {
                model: "m".to_owned(),
                in_use: true,
            }),
            Message::Stored(Stored {
                kind: "weight".to_owned(),
                name: "m".to_owned(),
            }),
            Message::RunProvenance(RunProvenance {
                run_id: "r".to_owned(),
                events: vec![ProvenanceEvent {
                    at_ms: 1,
                    kind: "step.completed".to_owned(),
                    detail: "{}".to_owned(),
                }],
            }),
            Message::RunTranscript(RunTranscript {
                run_id: "r".to_owned(),
                step_id: "s".to_owned(),
                attempt: 1,
                content: "hi".to_owned(),
            }),
            Message::RunArtifact(RunArtifact {
                run_id: "r".to_owned(),
                path: "out/a.txt".to_owned(),
                bytes: "00".to_owned(),
            }),
        ];
        for (index, payload) in messages.into_iter().enumerate() {
            let envelope = Envelope {
                epoch: 2,
                node_id: "n".to_owned(),
                seq: u64::try_from(index).unwrap_or(0) + 1,
                ack: None,
                payload,
            };
            let text = serde_json::to_string(&envelope);
            assert!(text.is_ok(), "{text:?}");
            let parsed: Result<Envelope, _> = serde_json::from_str(&text.unwrap_or_default());
            assert_eq!(parsed.ok(), Some(envelope));
        }
    }

    #[test]
    fn stale_authority_refusal_has_a_description() {
        let json = serde_json::to_string(&RefusalCode::StaleAuthority);
        assert_eq!(json.ok().as_deref(), Some("\"stale_authority\""));
        assert!(RefusalCode::StaleAuthority.to_string().contains("stale hub authority"));
    }

    #[test]
    fn source_spec_omits_absent_tag_and_quant() {
        let spec = SourceSpec {
            registry: "http://reg".to_owned(),
            repo: "org/model".to_owned(),
            sha256: "a".repeat(64),
            tag: None,
            quant: None,
        };
        let json = serde_json::to_string(&spec);
        let expected = format!("{{\"registry\":\"http://reg\",\"repo\":\"org/model\",\"sha256\":\"{}\"}}", "a".repeat(64));
        assert_eq!(json.ok().as_deref(), Some(expected.as_str()));
        let parsed: Result<SourceSpec, _> = serde_json::from_str(&expected);
        assert_eq!(parsed.ok(), Some(spec));
    }

    #[test]
    fn weight_not_found_refusal_has_a_description() {
        let json = serde_json::to_string(&RefusalCode::WeightNotFound);
        assert_eq!(json.ok().as_deref(), Some("\"weight_not_found\""));
        assert!(RefusalCode::WeightNotFound.to_string().contains("weight not found"));
    }

    #[test]
    fn runs_and_hitl_messages_roundtrip_as_snake_case() {
        let snapshot = RunsSnapshot {
            runs: vec![RunSnapshot {
                run_id: "r1".to_owned(),
                state: "completed_with_failures".to_owned(),
                created_ms: 1,
                updated_ms: 2,
                definition: "{}".to_owned(),
                steps: vec![StepSnapshot {
                    step_id: "s1".to_owned(),
                    origin: "authored".to_owned(),
                    pool_id: None,
                    state: "failed".to_owned(),
                    attempts: 3,
                    iterations: 1,
                    node_id: Some("n1".to_owned()),
                    port: Some("fail".to_owned()),
                    output: Some("boom".to_owned()),
                    injected: None,
                    queued_reason: Some("no eligible node".to_owned()),
                }],
                budgets: vec![LoopBudget { edge_index: 0, remaining: 2 }],
            }],
            decisions: vec![DecisionSnapshot {
                decision_id: "d1".to_owned(),
                run_id: "r1".to_owned(),
                step_id: Some("s1".to_owned()),
                kind: "recovery".to_owned(),
                state: "open".to_owned(),
                prompt: "proceed?".to_owned(),
                created_ms: 3,
                exchanges: vec![ExchangeSnapshot {
                    seq: 1,
                    author: "agent".to_owned(),
                    text: "need guidance".to_owned(),
                    created_ms: 4,
                }],
            }],
        };
        let json = serde_json::to_string(&Message::RunsSnapshot(snapshot.clone()));
        assert!(json.is_ok(), "{json:?}");
        let json = json.unwrap_or_default();
        assert!(json.contains("\"runs_snapshot\""), "{json}");
        assert!(json.contains("\"completed_with_failures\""), "{json}");
        assert!(json.contains("\"queued_reason\""), "{json}");
        let parsed: Result<Message, _> = serde_json::from_str(&json);
        assert_eq!(parsed.ok(), Some(Message::RunsSnapshot(snapshot)));

        let resolve = HitlResolve {
            decision_id: "d1".to_owned(),
            choice: "rerun".to_owned(),
            note: None,
            model: Some("m".to_owned()),
            role: None,
            definition: None,
        };
        let json = serde_json::to_string(&Message::HitlResolve(resolve.clone())).unwrap_or_default();
        assert!(!json.contains("\"note\""), "{json}");
        let parsed: Result<Message, _> = serde_json::from_str(&json);
        assert_eq!(parsed.ok(), Some(Message::HitlResolve(resolve)));

        let reframe = HitlReframe {
            decision_id: "d1".to_owned(),
            note: "try harder".to_owned(),
        };
        let json = serde_json::to_string(&Message::HitlReframe(reframe.clone())).unwrap_or_default();
        assert!(json.contains("\"hitl_reframe\""), "{json}");
        let parsed: Result<Message, _> = serde_json::from_str(&json);
        assert_eq!(parsed.ok(), Some(Message::HitlReframe(reframe)));

        let parsed: Result<Message, _> = serde_json::from_str("{\"type\":\"runs_request\"}");
        assert_eq!(parsed.ok(), Some(Message::RunsRequest));
        let parsed: Result<Message, _> = serde_json::from_str("{\"type\":\"hitl_resolved\",\"decision_id\":\"d1\"}");
        assert_eq!(parsed.ok(), Some(Message::HitlResolved(HitlResolved { decision_id: "d1".to_owned() })));
        let parsed: Result<Message, _> = serde_json::from_str("{\"type\":\"hitl_reframed\",\"decision_id\":\"d1\"}");
        assert_eq!(parsed.ok(), Some(Message::HitlReframed(HitlReframed { decision_id: "d1".to_owned() })));
        let parsed: Result<Message, _> = serde_json::from_str("{\"type\":\"hitl_rejected\",\"decision_id\":\"d1\",\"reason\":\"not open\"}");
        assert_eq!(
            parsed.ok(),
            Some(Message::HitlRejected(HitlRejected {
                decision_id: "d1".to_owned(),
                reason: "not open".to_owned()
            }))
        );
    }

    #[test]
    fn operator_surface_messages_round_trip() {
        let lab_snapshot = crate::cockpit::LabSnapshot {
            tiers: vec!["large".to_owned()],
            mappings: vec![crate::cockpit::LabMapping {
                role: "large".to_owned(),
                entries: vec![crate::cockpit::LabMappingEntry {
                    model: "m1".to_owned(),
                    footprint_bytes: Some(8 << 30),
                    source: None,
                }],
            }],
            migrations: vec![crate::cockpit::LabMigration {
                from: "old".to_owned(),
                to: "large".to_owned(),
            }],
        };
        let lab_update = crate::cockpit::LabUpdate {
            tiers: vec!["large".to_owned()],
            mappings: vec![crate::cockpit::LabMapping {
                role: "large".to_owned(),
                entries: vec![crate::cockpit::LabMappingEntry {
                    model: "m1".to_owned(),
                    footprint_bytes: None,
                    source: None,
                }],
            }],
            migrations: vec![],
        };
        let messages = vec![
            Message::LabRequest,
            Message::LabSnapshot(lab_snapshot),
            Message::LabUpdate(lab_update),
            Message::LabOutcome(crate::cockpit::LabOutcome { applied: true, reason: None }),
            Message::RosterAck(RosterAck {
                outcome: RosterOutcome::Admitted("n1".to_owned()),
            }),
            Message::RosterAck(RosterAck {
                outcome: RosterOutcome::Refused(RefusalCode::KeyMismatch),
            }),
            Message::StoragePressure(StoragePressure {
                free_bytes: 4,
                threshold_bytes: 8,
                under_pressure: true,
            }),
        ];
        for message in messages {
            let json = serde_json::to_string(&message);
            assert!(json.is_ok(), "{json:?}");
            let parsed: Result<Message, _> = serde_json::from_str(&json.unwrap_or_default());
            assert_eq!(parsed.ok(), Some(message.clone()));
        }
        let json = serde_json::to_string(&Message::LabRequest).unwrap_or_default();
        assert!(json.contains("\"lab_request\""), "{json}");
        let json = serde_json::to_string(&Message::RosterAck(RosterAck {
            outcome: RosterOutcome::Revoked("n".to_owned()),
        }))
        .unwrap_or_default();
        assert!(json.contains("\"revoked\""), "{json}");
    }
}
