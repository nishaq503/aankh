use std::time::Duration;

use anyhow::Context;
use anyhow::Result;
use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;
use tokio_tungstenite::WebSocketStream;

use crate::identity::NodeKey;
use crate::wire::envelope_for;
use crate::wire::next_frame;
use crate::wire::send_envelope;
use crate::wire::tls;

use aankh_protocol::Auth;
use aankh_protocol::Hello;
use aankh_protocol::Message;
use aankh_protocol::PROTOCOL_VERSION;
use aankh_protocol::RefusalCode;
use aankh_protocol::SeqState;
use aankh_protocol::challenge_sign_bytes;
use aankh_protocol::hello_sign_bytes;
use aankh_protocol::is_stale_epoch;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdminOutcome {
    Confirmed(String),
    Refused(RefusalCode),
}

pub async fn run_admin(hub_address: &str, key: &NodeKey, command: Message, expect_node_id: &str, timeout: Duration) -> Result<AdminOutcome> {
    let node_id = key.node_id();
    let (mut ws, mut seq, welcome_frame) = tokio::time::timeout(timeout, async {
        let mut ws = tls::connect(hub_address, None).await.context("dial hub")?;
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
        send_envelope(&mut ws, &envelope_for(0, &node_id, &mut seq, Message::Hello(hello))).await?;
        let frame = next_frame(&mut ws, &mut seq, "challenge").await?;
        let nonce = match frame.payload {
            Message::Challenge(challenge) => challenge.nonce,
            Message::Refused(_) => return Ok((ws, seq, frame)),
            other => anyhow::bail!("hub sent {other:?} during the admin handshake"),
        };
        let challenge_bytes = challenge_sign_bytes(&node_id, &nonce);
        let auth_signature = key.sign(&challenge_bytes);
        let auth = Message::Auth(Auth {
            signature: aankh_protocol::hex::encode(&auth_signature.to_bytes()),
        });
        send_envelope(&mut ws, &envelope_for(0, &node_id, &mut seq, auth)).await?;
        let welcome_frame = next_frame(&mut ws, &mut seq, "welcome").await?;
        Ok::<_, anyhow::Error>((ws, seq, welcome_frame))
    })
    .await
    .context("admin handshake timed out")??;
    let welcome_epoch = welcome_frame.epoch;
    match welcome_frame.payload {
        Message::Welcome(_) => {}
        Message::Refused(refused) => return Ok(AdminOutcome::Refused(refused.code)),
        other => anyhow::bail!("hub sent {other:?} instead of a welcome"),
    }
    send_envelope(&mut ws, &envelope_for(0, &node_id, &mut seq, command)).await?;
    let outcome = tokio::time::timeout(timeout, wait_for_confirmation(&mut ws, &mut seq, expect_node_id, welcome_epoch))
        .await
        .context("timed out waiting for the hub")??;
    Ok(outcome)
}

async fn wait_for_confirmation<S>(ws: &mut WebSocketStream<S>, seq: &mut SeqState, expect_node_id: &str, epoch_floor: u64) -> Result<AdminOutcome>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    loop {
        let frame = next_frame(ws, seq, "roster update").await?;
        if is_stale_epoch(frame.epoch, epoch_floor) {
            tracing::error!(frame_epoch = frame.epoch, known_epoch = epoch_floor, "stale-epoch frame rejected");
            anyhow::bail!("hub presented stale epoch authority");
        }
        match frame.payload {
            Message::RosterUpdate(update) => {
                let confirmed = update.added.iter().any(|entry| entry.node_id == expect_node_id) || update.revoked.iter().any(|id| id == expect_node_id);
                if confirmed {
                    return Ok(AdminOutcome::Confirmed(expect_node_id.to_owned()));
                }
            }
            Message::Refused(refused) => return Ok(AdminOutcome::Refused(refused.code)),
            other => tracing::debug!(?other, "ignoring admin frame"),
        }
    }
}
