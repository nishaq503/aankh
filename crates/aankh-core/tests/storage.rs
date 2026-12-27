use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use aankh_core::outbox::DEST_STORAGE;
use aankh_core::outbox::KIND_WEIGHTS;
use aankh_core::outbox::Outbox;
use aankh_core::outbox::OutboxConfig;
use aankh_core::weights;
use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use futures_util::SinkExt;
use futures_util::StreamExt;
use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use aankh_core::hub_state::HubSnapshot;
use aankh_core::identity::NodeKey;
use aankh_core::wire;
use aankh_core::wire::storage::CasOutcome;
use aankh_core::wire::storage::ReplicateOutcome;
use aankh_core::wire::tls;
use aankh_protocol::Auth;
use aankh_protocol::Challenge;
use aankh_protocol::Envelope;
use aankh_protocol::Hello;
use aankh_protocol::HubCurrentHub;
use aankh_protocol::HubRecord;
use aankh_protocol::HubReplicate;
use aankh_protocol::MAX_EPOCH_JUMP;
use aankh_protocol::Message;
use aankh_protocol::PROTOCOL_VERSION;
use aankh_protocol::RefusalCode;
use aankh_protocol::Role;
use aankh_protocol::RosterEntry;
use aankh_protocol::RunArtifact;
use aankh_protocol::RunProvenance;
use aankh_protocol::RunTranscript;
use aankh_protocol::SeqState;
use aankh_protocol::WeightGet;
use aankh_protocol::WeightPut;
use aankh_protocol::WeightUse;
use aankh_protocol::challenge_sign_bytes;
use aankh_protocol::hello_sign_bytes;

const CLIENT_TIMEOUT: Duration = Duration::from_secs(2);

fn scratch_dir(name: &str) -> Result<PathBuf> {
    let dir = std::env::temp_dir().join(format!("aankh-storage-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
    Ok(dir)
}

fn entry(key: &NodeKey, name: &str) -> RosterEntry {
    RosterEntry {
        node_id: key.node_id(),
        public_key: key.public_hex(),
        name: Some(name.to_owned()),
        tags: vec!["test".to_owned()],
        role: Role::Node,
    }
}

fn empty_snapshot(registry: Vec<RosterEntry>) -> Result<String> {
    let snapshot = HubSnapshot {
        registry,
        tiers: Vec::new(),
        role_mappings: Vec::new(),
        role_migrations: Vec::new(),
        runs: Vec::new(),
        decisions: Vec::new(),
        exchanges: Vec::new(),
        high_water: Vec::new(),
        rollups: Vec::new(),
        telemetry_durable: Vec::new(),
        workflow_defs: Vec::new(),
    };
    serde_json::to_string(&snapshot).context("serialize the snapshot")
}

struct StorageRig {
    address: String,
    store: Arc<wire::storage::StorageStore>,
    task: JoinHandle<()>,
}

async fn start_storage(root: &Path, name: &str) -> Result<StorageRig> {
    let data_dir = root.join(format!("storage-{name}"));
    std::fs::create_dir_all(&data_dir).with_context(|| format!("create {}", data_dir.display()))?;
    let store = Arc::new(wire::storage::StorageStore::open(&wire::storage::db_path(&data_dir)).context("open the storage store")?);
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.context("bind the storage listener")?;
    let port = listener.local_addr().context("the storage address")?.port();
    let storage_key = NodeKey::generate();
    let address = tls::format_address(&format!("127.0.0.1:{port}"), &storage_key.public_hex());
    let store_task = Arc::clone(&store);
    let task = tokio::spawn(async move {
        let _ = wire::storage::serve(listener, store_task, &storage_key).await;
    });
    Ok(StorageRig { address, store, task })
}

struct RawClient {
    ws: tls::ClientStream,
    seq: SeqState,
    node_id: String,
}

async fn raw_client(address: &str, key: &NodeKey) -> Result<RawClient> {
    let mut ws = tls::connect(address, None).await.context("dial storage")?;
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
    send_frame(&mut ws, &mut seq, &node_id, Message::Hello(hello)).await?;
    let challenge: Challenge = match recv_frame(&mut ws).await?.payload {
        Message::Challenge(challenge) => challenge,
        other => anyhow::bail!("storage sent {other:?} instead of a challenge"),
    };
    let auth_signature = key.sign(&challenge_sign_bytes(&node_id, &challenge.nonce));
    let auth = Message::Auth(Auth {
        signature: aankh_protocol::hex::encode(&auth_signature.to_bytes()),
    });
    send_frame(&mut ws, &mut seq, &node_id, auth).await?;
    Ok(RawClient { ws, seq, node_id })
}

async fn send_frame<S>(ws: &mut WebSocketStream<S>, seq: &mut SeqState, node_id: &str, payload: Message) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let envelope = Envelope {
        epoch: 0,
        node_id: node_id.to_owned(),
        seq: seq.next_seq(),
        ack: seq.ack(),
        payload,
    };
    let text = serde_json::to_string(&envelope).context("encode the storage frame")?;
    ws.send(WsMessage::from(text)).await.context("send the storage frame")?;
    ws.flush().await.context("flush the storage frame")?;
    Ok(())
}

async fn recv_frame<S>(ws: &mut WebSocketStream<S>) -> Result<Envelope>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let frame = ws.next().await.context("the storage frame")?;
            let frame = frame.context("the storage stream")?;
            let WsMessage::Text(data) = frame else { continue };
            let envelope: Envelope = serde_json::from_str(data.as_ref()).context("decode the storage envelope")?;
            return Ok(envelope);
        }
    })
    .await
    .context("timed out waiting for a storage frame")?
}

async fn request(client: &mut RawClient, payload: Message) -> Result<()> {
    send_frame(&mut client.ws, &mut client.seq, &client.node_id, payload).await
}

async fn respond(client: &mut RawClient) -> Result<Message> {
    Ok(recv_frame(&mut client.ws).await?.payload)
}

#[tokio::test]
async fn stray_machine_is_refused_everywhere_until_a_hub_bootstraps_the_roster() -> Result<()> {
    let root = scratch_dir("gating")?;
    let storage = start_storage(&root, "gating").await?;
    let hub_key = NodeKey::generate();
    let peer_key = NodeKey::generate();
    let stray_key = NodeKey::generate();
    storage.store.set_hub_ids([hub_key.node_id()]);

    let requests = [
        (
            Message::WeightGet(WeightGet {
                model: "m".to_owned(),
                offset: 0,
            }),
            RefusalCode::NotAdmitted,
        ),
        (
            Message::WeightPut(WeightPut {
                model: "m".to_owned(),
                bytes: String::new(),
                size_bytes: 0,
                seq: 0,
                chunks: 1,
            }),
            RefusalCode::NotAdmitted,
        ),
        (
            Message::WeightUse(WeightUse {
                model: "m".to_owned(),
                in_use: true,
            }),
            RefusalCode::NotAdmitted,
        ),
        (Message::HubDiscover, RefusalCode::NotAdmitted),
        (Message::HubStateRequest, RefusalCode::NotAuthorized),
        (
            Message::HubReplicate(HubReplicate {
                epoch: 1,
                address: "wss://127.0.0.1:9".to_owned(),
                snapshot_json: empty_snapshot(vec![entry(&stray_key, "stray")])?,
            }),
            RefusalCode::NotAuthorized,
        ),
        (
            Message::RunProvenance(RunProvenance {
                run_id: "r".to_owned(),
                events: Vec::new(),
            }),
            RefusalCode::NotAuthorized,
        ),
        (
            Message::RunTranscript(RunTranscript {
                run_id: "r".to_owned(),
                step_id: "s".to_owned(),
                attempt: 1,
                content: String::new(),
            }),
            RefusalCode::NotAuthorized,
        ),
        (
            Message::RunArtifact(RunArtifact {
                run_id: "r".to_owned(),
                path: "f".to_owned(),
                bytes: String::new(),
            }),
            RefusalCode::NotAuthorized,
        ),
    ];
    for (payload, expected) in requests {
        let mut stray = raw_client(&storage.address, &stray_key).await?;
        let label = format!("{payload:?}");
        request(&mut stray, payload).await?;
        let Message::Refused(refused) = respond(&mut stray).await? else {
            anyhow::bail!("{label} from a stray machine must be refused");
        };
        ensure!(refused.code == expected, "{label} refused with {}", refused.code);
    }

    let swap = wire::storage::cas_record(
        &storage.address,
        &stray_key,
        0,
        &HubRecord {
            node_id: stray_key.node_id(),
            address: "wss://127.0.0.1:9".to_owned(),
            epoch: 1,
        },
        CLIENT_TIMEOUT,
    )
    .await?;
    ensure!(swap == CasOutcome::Refused(RefusalCode::NotAuthorized), "stray CAS: {swap:?}");
    ensure!(storage.store.hub_record()?.is_none(), "a stray must not claim the hub record");
    ensure!(storage.store.roster()?.is_empty(), "a stray must not seed the roster");

    let mut hub = raw_client(&storage.address, &hub_key).await?;
    request(&mut hub, Message::HubDiscover).await?;
    let Message::HubCurrentHub(HubCurrentHub { record }) = respond(&mut hub).await? else {
        anyhow::bail!("discovery must answer a hub-eligible machine");
    };
    ensure!(record.is_none(), "fresh storage must hold no hub record: {record:?}");

    let snapshot_json = empty_snapshot(vec![entry(&hub_key, "hub"), entry(&peer_key, "peer")])?;
    let outcome = wire::storage::replicate(&storage.address, &hub_key, 1, "wss://127.0.0.1:9", &snapshot_json, CLIENT_TIMEOUT).await?;
    ensure!(outcome == ReplicateOutcome::Replicated(1), "bootstrap replication: {outcome:?}");

    let missing = wire::storage::weight_get(&storage.address, &peer_key, "missing", CLIENT_TIMEOUT).await?;
    ensure!(missing.is_none(), "an admitted weight fetch must be answered after replication");
    let stray = wire::storage::weight_get(&storage.address, &stray_key, "missing", CLIENT_TIMEOUT).await;
    ensure!(stray.is_err(), "a stray stays out of a populated roster");

    storage.task.abort();
    Ok(())
}

#[tokio::test]
async fn admitted_non_hub_member_cannot_touch_hub_state_or_runs() -> Result<()> {
    let root = scratch_dir("member")?;
    let storage = start_storage(&root, "member").await?;
    let hub_key = NodeKey::generate();
    let member_key = NodeKey::generate();
    storage.store.set_hub_ids([hub_key.node_id()]);
    let snapshot_json = empty_snapshot(vec![entry(&hub_key, "hub"), entry(&member_key, "member")])?;
    let outcome = wire::storage::replicate(&storage.address, &hub_key, 1, "wss://127.0.0.1:9", &snapshot_json, CLIENT_TIMEOUT).await?;
    ensure!(outcome == ReplicateOutcome::Replicated(1), "bootstrap replication: {outcome:?}");
    let record = storage.store.hub_record()?;

    let replicated = wire::storage::replicate(&storage.address, &member_key, 2, "wss://127.0.0.1:10", &snapshot_json, CLIENT_TIMEOUT).await?;
    ensure!(
        replicated == ReplicateOutcome::Refused(RefusalCode::NotAuthorized),
        "member replication: {replicated:?}"
    );
    let swap = wire::storage::cas_record(
        &storage.address,
        &member_key,
        1,
        &HubRecord {
            node_id: member_key.node_id(),
            address: "wss://127.0.0.1:10".to_owned(),
            epoch: 2,
        },
        CLIENT_TIMEOUT,
    )
    .await?;
    ensure!(swap == CasOutcome::Refused(RefusalCode::NotAuthorized), "member CAS: {swap:?}");
    let fetched = wire::storage::fetch_state(&storage.address, &member_key, CLIENT_TIMEOUT).await;
    ensure!(fetched.is_err(), "a member must not fetch hub state");
    let mut member = raw_client(&storage.address, &member_key).await?;
    request(
        &mut member,
        Message::RunTranscript(RunTranscript {
            run_id: "r".to_owned(),
            step_id: "s".to_owned(),
            attempt: 1,
            content: "forged".to_owned(),
        }),
    )
    .await?;
    let Message::Refused(refused) = respond(&mut member).await? else {
        anyhow::bail!("a member run write must be refused");
    };
    ensure!(refused.code == RefusalCode::NotAuthorized, "member run write: {}", refused.code);
    ensure!(storage.store.list_runs()?.is_empty(), "a refused run write must not land");
    ensure!(storage.store.hub_record()? == record, "a member must not move the hub record");

    storage.task.abort();
    Ok(())
}

#[tokio::test]
async fn junk_snapshots_and_implausible_epochs_leave_storage_intact() -> Result<()> {
    let root = scratch_dir("junk")?;
    let storage = start_storage(&root, "junk").await?;
    let hub_key = NodeKey::generate();
    let other_key = NodeKey::generate();
    storage.store.set_hub_ids([hub_key.node_id(), other_key.node_id()]);
    let snapshot_json = empty_snapshot(vec![entry(&hub_key, "hub")])?;
    let outcome = wire::storage::replicate(&storage.address, &hub_key, 1, "wss://127.0.0.1:9", &snapshot_json, CLIENT_TIMEOUT).await?;
    ensure!(outcome == ReplicateOutcome::Replicated(1), "bootstrap replication: {outcome:?}");
    let record = storage.store.hub_record()?;
    let roster = storage.store.roster()?;

    let junk = wire::storage::replicate(&storage.address, &hub_key, 1, "wss://127.0.0.1:9", "junk", CLIENT_TIMEOUT).await?;
    ensure!(
        junk == ReplicateOutcome::Refused(RefusalCode::Malformed),
        "a junk snapshot must be refused: {junk:?}"
    );
    let jump = 1 + MAX_EPOCH_JUMP + 1;
    let replicated = wire::storage::replicate(&storage.address, &hub_key, jump, "wss://127.0.0.1:9", &snapshot_json, CLIENT_TIMEOUT).await?;
    ensure!(
        replicated == ReplicateOutcome::Refused(RefusalCode::StaleAuthority),
        "implausible replication epoch: {replicated:?}"
    );
    let mut next = HubRecord {
        node_id: hub_key.node_id(),
        address: "wss://127.0.0.1:9".to_owned(),
        epoch: jump,
    };
    let swap = wire::storage::cas_record(&storage.address, &hub_key, 1, &next, CLIENT_TIMEOUT).await?;
    ensure!(swap == CasOutcome::Refused(RefusalCode::Malformed), "implausible CAS epoch: {swap:?}");
    next.epoch = 2;
    let swap = wire::storage::cas_record(&storage.address, &other_key, 1, &next, CLIENT_TIMEOUT).await?;
    ensure!(swap == CasOutcome::Refused(RefusalCode::NotAuthorized), "CAS naming another node: {swap:?}");

    ensure!(storage.store.hub_snapshot()? == Some(snapshot_json), "the stored snapshot must be intact");
    ensure!(storage.store.roster()? == roster, "the stored roster must be intact");
    ensure!(storage.store.hub_record()? == record, "the hub record must be intact");

    storage.task.abort();
    Ok(())
}

#[tokio::test]
async fn a_node_cannot_release_another_nodes_pin_or_overwrite_a_weight() -> Result<()> {
    let root = scratch_dir("pins")?;
    let storage = start_storage(&root, "pins").await?;
    let owner = NodeKey::generate();
    let other = NodeKey::generate();
    storage.store.set_roster(&[entry(&owner, "owner"), entry(&other, "other")])?;
    let outbox = Outbox::open(
        Path::new(":memory:"),
        OutboxConfig {
            ram_bytes: 1 << 20,
            disk_bytes: 1 << 20,
        },
    )?;
    weights::queue_weight_upload(&outbox, "m", b"original", 64)?;
    ensure!(wire::storage::push_once(&storage.address, &owner, &outbox).await?, "upload failed");
    wire::storage::weight_use(&storage.address, &owner, "m", true, CLIENT_TIMEOUT).await?;
    wire::storage::weight_use(&storage.address, &other, "m", false, CLIENT_TIMEOUT).await?;
    storage.store.set_eviction_floor(1u64 << 62)?;
    let evicted = storage.store.evict_weights_with(0)?;
    ensure!(evicted.is_empty(), "another node must not release the pin: {evicted:?}");

    storage.store.set_eviction_floor(0)?;
    weights::queue_weight_upload(&outbox, "m", b"poisoned", 64)?;
    wire::storage::push_once(&storage.address, &other, &outbox).await?;
    let got = wire::storage::weight_get(&storage.address, &owner, "m", CLIENT_TIMEOUT).await?;
    ensure!(got.as_deref() == Some(&b"original"[..]), "a non-hub upload must not overwrite: {got:?}");

    storage.task.abort();
    Ok(())
}

#[tokio::test]
async fn chunked_weight_rides_the_outbox_and_reassembles() -> Result<()> {
    let root = scratch_dir("chunks")?;
    let storage = start_storage(&root, "chunks").await?;
    let key = NodeKey::generate();
    storage.store.set_roster(&[entry(&key, "up")])?;
    let outbox = Outbox::open(
        Path::new(":memory:"),
        OutboxConfig {
            ram_bytes: 1 << 20,
            disk_bytes: 1 << 20,
        },
    )
    .context("open the test outbox")?;
    let data: Vec<u8> = (0..200u32).map(|index| u8::try_from(index % 251).unwrap_or(0)).collect();
    weights::queue_weight_upload(&outbox, "big-model", &data, 64)?;
    let delivered = wire::storage::push_once(&storage.address, &key, &outbox).await?;
    ensure!(delivered, "no weight chunk was delivered");
    ensure!(
        outbox.pending(DEST_STORAGE, KIND_WEIGHTS, 64)?.is_empty(),
        "delivered chunk rows must be acknowledged"
    );
    let got = wire::storage::weight_get(&storage.address, &key, "big-model", Duration::from_secs(5)).await?;
    ensure!(got.as_deref() == Some(data.as_slice()), "the reassembled weight must match the upload");
    let rows = storage.store.weight_list()?;
    ensure!(
        rows.iter().any(|row| row.model == "big-model" && row.size_bytes == 200),
        "the weight registry row is missing: {rows:?}"
    );

    weights::queue_weight_upload(&outbox, "small-model", b"tiny", 64)?;
    let delivered = wire::storage::push_once(&storage.address, &key, &outbox).await?;
    ensure!(delivered, "the single-chunk weight was not delivered");
    let got = wire::storage::weight_get(&storage.address, &key, "small-model", Duration::from_secs(5)).await?;
    ensure!(got.as_deref() == Some(&b"tiny"[..]), "the single-chunk weight must round-trip");

    storage.task.abort();
    Ok(())
}

#[tokio::test]
async fn storage_serves_a_weight_larger_than_one_get_chunk() -> Result<()> {
    let root = scratch_dir("get-chunk")?;
    let storage = start_storage(&root, "get-chunk").await?;
    let key = NodeKey::generate();
    storage.store.set_roster(&[entry(&key, "up")])?;
    let outbox = Outbox::open(
        Path::new(":memory:"),
        OutboxConfig {
            ram_bytes: 4 << 20,
            disk_bytes: 64 << 20,
        },
    )
    .context("open the test outbox")?;
    let size = usize::try_from(wire::storage::WEIGHT_CHUNK_BYTES + 1).context("the get chunk constant is out of range")?;
    let data = vec![0xA5u8; size];
    weights::queue_weight_upload(&outbox, "huge-model", &data, 1 << 20)?;
    let delivered = wire::storage::push_once(&storage.address, &key, &outbox).await?;
    ensure!(delivered, "the huge weight chunks were not delivered");
    let got = wire::storage::weight_get(&storage.address, &key, "huge-model", Duration::from_secs(30)).await?;
    ensure!(got.as_deref() == Some(data.as_slice()), "a multi-chunk fetch must reassemble the full weight");
    storage.task.abort();
    Ok(())
}

#[tokio::test]
async fn a_shed_chunk_aborts_the_upload_and_drains_its_rows() -> Result<()> {
    let root = scratch_dir("gap")?;
    let storage = start_storage(&root, "gap").await?;
    let key = NodeKey::generate();
    storage.store.set_roster(&[entry(&key, "up")])?;
    let outbox = Outbox::open(
        Path::new(":memory:"),
        OutboxConfig {
            ram_bytes: 1 << 20,
            disk_bytes: 1 << 20,
        },
    )
    .context("open the test outbox")?;
    let data = vec![0x5Au8; 100];
    weights::queue_weight_upload(&outbox, "gap-model", &data, 32)?;
    outbox.acknowledge(DEST_STORAGE, KIND_WEIGHTS, 1)?;
    let delivered = wire::storage::push_once(&storage.address, &key, &outbox).await?;
    ensure!(!delivered, "a gapped upload must not report delivery");
    ensure!(
        outbox.pending(DEST_STORAGE, KIND_WEIGHTS, 64)?.is_empty(),
        "the rows of an aborted upload must drain"
    );
    let rows = storage.store.weight_list()?;
    ensure!(rows.is_empty(), "no partial weight may register: {rows:?}");
    storage.task.abort();
    Ok(())
}

async fn start_registry(body: Vec<u8>) -> Result<String> {
    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.context("bind registry")?;
    let port = listener.local_addr().context("registry address")?.port();
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _peer)) = listener.accept().await else {
                break;
            };
            let body = body.clone();
            tokio::spawn(async move {
                let mut scratch = [0u8; 8192];
                let _ = stream.read(&mut scratch).await;
                let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len());
                let _ = stream.write_all(head.as_bytes()).await;
                let _ = stream.write_all(&body).await;
            });
        }
    });
    Ok(format!("http://127.0.0.1:{port}"))
}

#[tokio::test]
async fn run_provenance_flushes_to_the_storage_run_tree() -> Result<()> {
    use aankh_core::outbox::KIND_PROVENANCE;
    use aankh_protocol::ProvenanceEvent;
    let root = scratch_dir("provenance")?;
    let storage = start_storage(&root, "provenance").await?;
    let key = NodeKey::generate();
    storage.store.set_roster(&[entry(&key, "up")])?;
    storage.store.set_hub_ids([key.node_id()]);
    let data_dir = root.join("storage-provenance");
    let outbox = Outbox::open(
        Path::new(":memory:"),
        OutboxConfig {
            ram_bytes: 1 << 20,
            disk_bytes: 1 << 20,
        },
    )?;
    let events = vec![
        ProvenanceEvent {
            at_ms: 1,
            kind: "step.dispatched".to_owned(),
            detail: "build dispatched to rig".to_owned(),
        },
        ProvenanceEvent {
            at_ms: 2,
            kind: "step.completed".to_owned(),
            detail: "build completed".to_owned(),
        },
    ];
    let messages: Vec<Message> = vec![
        Message::RunProvenance(RunProvenance {
            run_id: "run-42".to_owned(),
            events,
        }),
        Message::RunTranscript(RunTranscript {
            run_id: "run-42".to_owned(),
            step_id: "build".to_owned(),
            attempt: 1,
            content: "transcript body".to_owned(),
        }),
        Message::RunArtifact(RunArtifact {
            run_id: "run-42".to_owned(),
            path: "out/report.txt".to_owned(),
            bytes: aankh_protocol::hex::encode(b"artifact bytes"),
        }),
    ];
    for message in messages {
        let text = serde_json::to_string(&message).context("serialize provenance")?;
        outbox.push(DEST_STORAGE, KIND_PROVENANCE, text).context("queue provenance")?;
        outbox.commit().context("commit provenance")?;
    }
    let delivered = wire::storage::push_once(&storage.address, &key, &outbox).await.context("flush provenance")?;
    ensure!(delivered, "the outbox must carry provenance to storage");
    ensure!(
        outbox.pending(DEST_STORAGE, KIND_PROVENANCE, 8).context("inspect outbox")?.is_empty(),
        "flushed provenance rows must be acknowledged"
    );
    let runs = storage.store.list_runs().context("list run trees")?;
    ensure!(runs.len() == 1, "exactly one run tree must land: {runs:?}");
    ensure!(
        runs[0].run_id == weights::safe_key("run-42") && runs[0].files == 3,
        "the run tree must hold the full record: {:?}",
        runs[0]
    );
    let run_dir = data_dir.join("runs").join(weights::safe_key("run-42"));
    let events_text = std::fs::read_to_string(run_dir.join("events.jsonl")).context("read events")?;
    ensure!(
        events_text.contains("step.dispatched") && events_text.contains("build completed"),
        "events.jsonl must carry the flushed events: {events_text}"
    );
    let transcript = std::fs::read_to_string(run_dir.join("transcripts").join("build-a1.txt")).context("read transcript")?;
    ensure!(transcript == "transcript body", "the transcript must land verbatim: {transcript}");
    let artifact = std::fs::read(run_dir.join("files").join("out").join("report.txt")).context("read artifact")?;
    ensure!(artifact == b"artifact bytes", "the artifact must land verbatim: {artifact:?}");
    storage.task.abort();
    let reopened = wire::storage::StorageStore::open(&wire::storage::db_path(&data_dir)).context("reopen storage")?;
    let runs = reopened.list_runs().context("list run trees after restart")?;
    ensure!(runs.len() == 1 && runs[0].files == 3, "the run record must survive a storage restart: {runs:?}");
    Ok(())
}

#[tokio::test]
async fn human_decided_purge_reclaims_storage_and_spares_in_use_pins() -> Result<()> {
    use aankh_protocol::ProvenanceEvent;
    let root = scratch_dir("purge")?;
    let storage = start_storage(&root, "purge").await?;
    let data_dir = root.join("storage-purge");
    let key = NodeKey::generate();
    storage.store.set_roster(&[entry(&key, "up")])?;
    storage.store.set_hub_ids([key.node_id()]);
    let outbox = Outbox::open(
        Path::new(":memory:"),
        OutboxConfig {
            ram_bytes: 1 << 20,
            disk_bytes: 1 << 20,
        },
    )?;
    weights::queue_weight_upload(&outbox, "in-use-model", b"pinned weight bytes", 64).context("queue pinned weight")?;
    weights::queue_weight_upload(&outbox, "idle-model", b"idle weight bytes", 64).context("queue idle weight")?;
    let delivered = wire::storage::push_once(&storage.address, &key, &outbox).await.context("upload weights")?;
    ensure!(delivered, "weights must reach the storage cache tier");
    let mut client = raw_client(&storage.address, &key).await?;
    request(
        &mut client,
        Message::WeightUse(WeightUse {
            model: "in-use-model".to_owned(),
            in_use: true,
        }),
    )
    .await?;
    let Message::Stored(stored) = respond(&mut client).await? else {
        anyhow::bail!("the pin must be acknowledged");
    };
    ensure!(stored.kind == "weight_use", "pin ack kind: {}", stored.kind);
    let rows = storage.store.weight_list().context("read weight registry")?;
    ensure!(
        rows.iter().any(|row| row.model == "in-use-model" && row.in_use),
        "the in-use pin must be recorded: {rows:?}"
    );
    storage.store.set_pressure_threshold(1u64 << 62).context("set pressure threshold")?;
    ensure!(
        storage.store.under_pressure().context("read pressure")?,
        "a nearly full disk must prompt the operator"
    );
    storage.store.set_eviction_floor(1u64 << 62).context("set eviction floor")?;
    let evicted = storage.store.evict_weights_with(0).context("evict under pressure")?;
    ensure!(
        evicted == vec!["idle-model".to_owned()],
        "eviction must spare the in-use pin above the floor: {evicted:?}"
    );
    request(
        &mut client,
        Message::RunProvenance(RunProvenance {
            run_id: "run-9".to_owned(),
            events: vec![ProvenanceEvent {
                at_ms: 1,
                kind: "run.started".to_owned(),
                detail: "operator run".to_owned(),
            }],
        }),
    )
    .await?;
    let Message::Stored(_) = respond(&mut client).await? else {
        anyhow::bail!("provenance must be acknowledged");
    };
    ensure!(
        storage.store.purge_run("run-9").context("purge run tree")?,
        "purge must report the reclaimed run tree"
    );
    ensure!(
        storage.store.list_runs().context("list run trees")?.is_empty(),
        "the purged run tree must be gone"
    );
    ensure!(
        !storage.store.purge_run("ghost-run").context("purge unknown run")?,
        "purging an unknown run must report nothing"
    );
    for reserved in ["", ".", ".."] {
        ensure!(
            !storage.store.purge_run(reserved).context("purge reserved run id")?,
            "run id {reserved:?} must not name a directory outside one run"
        );
    }
    ensure!(
        storage.store.purge_weight("in-use-model").context("purge weight")?,
        "an operator purge must override the in-use pin"
    );
    let rows = storage.store.weight_list().context("read weight registry")?;
    ensure!(rows.iter().all(|row| row.model != "in-use-model"), "the purged weight must be gone: {rows:?}");
    ensure!(
        !storage.store.purge_weight("in-use-model").context("purge weight again")?,
        "a second purge must report nothing"
    );
    storage.task.abort();
    let reopened = wire::storage::StorageStore::open(&wire::storage::db_path(&data_dir)).context("reopen storage")?;
    ensure!(reopened.list_runs().context("list runs")?.is_empty(), "the purged run tree must not resurrect");
    let weights = reopened.weight_list().context("list weights")?;
    ensure!(
        weights.iter().all(|row| row.model != "in-use-model"),
        "the purged weight must not resurrect: {weights:?}"
    );
    let weights_dir = data_dir.join("weights");
    ensure!(!weights_dir.join("in-use-model").exists(), "the purged weight file must be reclaimed");
    ensure!(!weights_dir.join("idle-model").exists(), "the evicted weight file must be reclaimed");
    Ok(())
}

#[tokio::test]
async fn registry_pull_uploads_the_weight_to_the_storage_cache_tier() -> Result<()> {
    use aankh_core::weights::WeightCache;
    use aankh_protocol::SourceSpec;
    let root = scratch_dir("tiering")?;
    let storage = start_storage(&root, "tiering").await?;
    let key = NodeKey::generate();
    storage.store.set_roster(&[entry(&key, "up")])?;
    let weight = b"tiered weight payload".to_vec();
    let registry = start_registry(weight.clone()).await?;
    let cache = WeightCache::open(&root.join("node-cache"), 0).context("open node cache")?;
    let outbox = Outbox::open(
        Path::new(":memory:"),
        OutboxConfig {
            ram_bytes: 1 << 20,
            disk_bytes: 1 << 20,
        },
    )?;
    let spec = SourceSpec {
        registry,
        repo: "org/tier-model".to_owned(),
        tag: None,
        quant: None,
    };
    let path = weights::ensure_weight(&cache, Some(&outbox), Some(&storage.address), &key, Some(&spec), "tier-model")
        .await
        .context("ensure weight")?;
    ensure!(path == cache.path_for("tier-model"), "the pulled weight must land in the node cache");
    ensure!(
        cache.get("tier-model").context("read node cache")?.as_deref() == Some(weight.as_slice()),
        "the node cache must hold the pulled bytes"
    );
    ensure!(
        !outbox.pending(DEST_STORAGE, KIND_WEIGHTS, 64).context("inspect outbox")?.is_empty(),
        "the upload-on-use row must be queued"
    );
    let delivered = wire::storage::push_once(&storage.address, &key, &outbox).await.context("push upload")?;
    ensure!(delivered, "the weight upload must reach storage");
    let rows = storage.store.weight_list().context("read weight registry")?;
    ensure!(
        rows.iter().any(|row| row.model == "tier-model" && row.size_bytes == weight.len() as u64),
        "the storage cache tier must hold the weight: {rows:?}"
    );
    weights::ensure_weight(&cache, Some(&outbox), Some(&storage.address), &key, Some(&spec), "tier-model")
        .await
        .context("ensure weight again")?;
    ensure!(
        outbox.pending(DEST_STORAGE, KIND_WEIGHTS, 64).context("inspect outbox")?.is_empty(),
        "a node cache hit must not re-upload"
    );
    let mut client = raw_client(&storage.address, &key).await?;
    request(
        &mut client,
        Message::WeightUse(WeightUse {
            model: "tier-model".to_owned(),
            in_use: true,
        }),
    )
    .await?;
    let Message::Stored(_) = respond(&mut client).await? else {
        anyhow::bail!("the pin must be acknowledged");
    };
    storage.store.set_eviction_floor(1u64 << 62).context("set eviction floor")?;
    let evicted = storage.store.evict_weights_with(0).context("evict under pressure")?;
    ensure!(evicted.is_empty(), "the in-use weight must not be evicted: {evicted:?}");
    storage.task.abort();
    Ok(())
}
