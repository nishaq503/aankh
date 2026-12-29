pub mod admin;
pub mod hub;
pub mod node;
pub mod peer;
pub mod storage;
pub mod tls;

use anyhow::Context;
use anyhow::Result;
use ed25519_dalek::Signature;
use ed25519_dalek::VerifyingKey;
use futures_util::SinkExt;
use futures_util::StreamExt;
use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use aankh_protocol::Envelope;
use aankh_protocol::Hello;
use aankh_protocol::Message;
use aankh_protocol::PROTOCOL_VERSION;
use aankh_protocol::RefusalCode;
use aankh_protocol::RosterEntry;
use aankh_protocol::SeqState;
use aankh_protocol::derive_node_id;
use aankh_protocol::hello_sign_bytes;
use aankh_protocol::version_major;

pub(crate) async fn send_envelope<S>(ws: &mut WebSocketStream<S>, envelope: &Envelope) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let text = serde_json::to_string(envelope).context("serialize envelope")?;
    ws.send(WsMessage::from(text)).await.context("send envelope")?;
    ws.flush().await.context("flush envelope")?;
    Ok(())
}

pub(crate) async fn recv_envelope<S>(ws: &mut WebSocketStream<S>) -> Result<Option<Envelope>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    loop {
        let Some(frame) = ws.next().await else {
            return Ok(None);
        };
        let frame = frame.context("websocket frame")?;
        match frame {
            WsMessage::Text(data) => {
                let text = data.to_string();
                let envelope: Envelope = serde_json::from_str(&text).context("parse envelope")?;
                return Ok(Some(envelope));
            }
            WsMessage::Close(_) => return Ok(None),
            WsMessage::Ping(_) | WsMessage::Pong(_) => {}
            WsMessage::Binary(_) | WsMessage::Frame(_) => anyhow::bail!("non-text frame on the JSON channel"),
        }
    }
}

pub(crate) async fn next_frame<S>(ws: &mut WebSocketStream<S>, seq: &mut SeqState, what: &str) -> Result<Envelope>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    loop {
        let Some(frame) = recv_envelope(ws).await.context("read hub frame")? else {
            anyhow::bail!("hub closed while waiting for {what}");
        };
        if !seq.observe(frame.seq) {
            continue;
        }
        return Ok(frame);
    }
}

pub(crate) fn envelope_for(epoch: u64, node_id: &str, seq: &mut SeqState, payload: Message) -> Envelope {
    Envelope {
        epoch,
        node_id: node_id.to_owned(),
        seq: seq.next_seq(),
        ack: seq.ack(),
        payload,
    }
}

pub(crate) fn decode_hex_array<const N: usize>(text: &str) -> std::result::Result<[u8; N], RefusalCode> {
    let bytes = aankh_protocol::hex::decode(text).map_err(|_| RefusalCode::Malformed)?;
    bytes.try_into().map_err(|_| RefusalCode::Malformed)
}

pub(crate) fn verify_signature(public_key_hex: &str, message: &[u8], signature_hex: &str) -> std::result::Result<bool, RefusalCode> {
    let key_bytes = decode_hex_array::<32>(public_key_hex)?;
    let signature_bytes = decode_hex_array::<64>(signature_hex)?;
    let verifying = VerifyingKey::from_bytes(&key_bytes).map_err(|_| RefusalCode::Malformed)?;
    let signature = Signature::from_bytes(&signature_bytes);
    Ok(verifying.verify_strict(message, &signature).is_ok())
}

pub(crate) fn random_nonce_hex() -> String {
    use rand_core::RngCore;
    let mut nonce = [0u8; 32];
    rand_core::OsRng.fill_bytes(&mut nonce);
    aankh_protocol::hex::encode(&nonce)
}

pub(crate) fn authenticate_hello(hello: &Hello, roster: &[RosterEntry]) -> std::result::Result<(), RefusalCode> {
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
