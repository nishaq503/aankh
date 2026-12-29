use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use anyhow::Result;
use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;
use tokio::net::TcpListener;
use tokio::net::TcpStream;
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::WebSocketStream;
use tracing::debug;
use tracing::error;
use tracing::info;
use tracing::warn;

use crate::identity::NodeKey;
use crate::roster::RosterStore;
use crate::wire::authenticate_hello;
use crate::wire::envelope_for;
use crate::wire::random_nonce_hex;
use crate::wire::recv_envelope;
use crate::wire::send_envelope;
use crate::wire::tls;
use crate::wire::verify_signature;

use aankh_protocol::Auth;
use aankh_protocol::Challenge;
use aankh_protocol::Hello;
use aankh_protocol::Message;
use aankh_protocol::PROTOCOL_VERSION;
use aankh_protocol::PeerConfirmOutcome;
use aankh_protocol::PeerConfirmStatus;
use aankh_protocol::RefusalCode;
use aankh_protocol::Refused;
use aankh_protocol::RosterEntry;
use aankh_protocol::SeqState;
use aankh_protocol::challenge_sign_bytes;
use aankh_protocol::hello_sign_bytes;

const PEER_EPOCH: u64 = 0;

pub async fn serve(listener: TcpListener, roster: Arc<RosterStore>, key: &NodeKey) -> Result<()> {
    let addr = listener.local_addr().context("peer wire local address")?;
    let acceptor = tls::acceptor(key)?;
    info!(addr = %addr, "peer wire server listening");
    serve_loop(listener, acceptor, roster, key.node_id()).await;
    Ok(())
}

async fn serve_loop(listener: TcpListener, acceptor: TlsAcceptor, roster: Arc<RosterStore>, node_id: String) {
    loop {
        match listener.accept().await {
            Ok((stream, peer)) => {
                let acceptor = acceptor.clone();
                let roster = Arc::clone(&roster);
                let node_id = node_id.clone();
                tokio::spawn(async move {
                    if let Err(error) = confirm_session(stream, acceptor, roster, node_id, peer).await {
                        debug!(%error, %peer, "peer confirmation connection ended");
                    }
                });
            }
            Err(error) => error!(%error, "peer wire accept failed"),
        }
    }
}

async fn confirm_session(stream: TcpStream, acceptor: TlsAcceptor, roster: Arc<RosterStore>, node_id: String, peer: SocketAddr) -> Result<()> {
    tokio::time::timeout(tls::HANDSHAKE_TIMEOUT, confirm_exchange(stream, acceptor, roster, node_id, peer))
        .await
        .context("peer confirmation exchange timed out")?
}

async fn confirm_exchange(stream: TcpStream, acceptor: TlsAcceptor, roster: Arc<RosterStore>, node_id: String, peer: SocketAddr) -> Result<()> {
    let mut ws = tls::accept(&acceptor, stream, None).await?;
    let mut seq = SeqState::default();
    let Some(hello_envelope) = recv_envelope(&mut ws).await.context("read peer hello")? else {
        refuse(&mut ws, &node_id, &mut seq, RefusalCode::ProtocolViolation).await;
        return Ok(());
    };
    let Message::Hello(hello) = hello_envelope.payload else {
        refuse(&mut ws, &node_id, &mut seq, RefusalCode::ProtocolViolation).await;
        return Ok(());
    };
    let entries = roster.entries().context("read roster")?;
    if let Err(code) = authenticate_hello(&hello, &entries) {
        warn!(%code, %peer, "peer hello refused");
        refuse(&mut ws, &node_id, &mut seq, code).await;
        return Ok(());
    }
    let nonce = random_nonce_hex();
    let challenge = envelope_for(PEER_EPOCH, &node_id, &mut seq, Message::Challenge(Challenge { nonce: nonce.clone() }));
    send_envelope(&mut ws, &challenge).await?;
    let Some(auth_envelope) = recv_envelope(&mut ws).await.context("read peer auth")? else {
        refuse(&mut ws, &node_id, &mut seq, RefusalCode::ProtocolViolation).await;
        return Ok(());
    };
    let Message::Auth(auth) = auth_envelope.payload else {
        refuse(&mut ws, &node_id, &mut seq, RefusalCode::ProtocolViolation).await;
        return Ok(());
    };
    let challenge_bytes = challenge_sign_bytes(&hello.node_id, &nonce);
    let outcome = match verify_signature(&hello.public_key, &challenge_bytes, &auth.signature) {
        Ok(true) => {
            info!(node_id = %hello.node_id, %peer, "peer confirmation succeeded");
            Message::Confirmed
        }
        Ok(false) => {
            warn!(%peer, "peer challenge response invalid");
            Message::Refused(Refused { code: RefusalCode::AuthFailed })
        }
        Err(code) => Message::Refused(Refused { code }),
    };
    let envelope = envelope_for(PEER_EPOCH, &node_id, &mut seq, outcome);
    send_envelope(&mut ws, &envelope).await.ok();
    let _ = ws.close(None).await;
    Ok(())
}

async fn refuse<S>(ws: &mut WebSocketStream<S>, node_id: &str, seq: &mut SeqState, code: RefusalCode)
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let envelope = envelope_for(PEER_EPOCH, node_id, seq, Message::Refused(Refused { code }));
    if send_envelope(ws, &envelope).await.is_err() {
        return;
    }
    let _ = ws.close(None).await;
}

pub async fn confirm(entry: &RosterEntry, key: &NodeKey, name: Option<&str>, tags: &[String], timeout: Duration) -> PeerConfirmStatus {
    let node_id = entry.node_id.clone();
    let dial = tokio::time::timeout(timeout, confirm_inner(entry, key, name, tags)).await;
    let outcome = match dial {
        Ok(Ok(outcome)) => outcome,
        Ok(Err(error)) => {
            warn!(%error, node_id = %node_id, "peer confirmation did not complete");
            PeerConfirmOutcome::Unreachable
        }
        Err(_) => {
            warn!(node_id = %node_id, "peer confirmation timed out");
            PeerConfirmOutcome::Unreachable
        }
    };
    PeerConfirmStatus { node_id, outcome }
}

pub async fn confirm_all(entries: &[RosterEntry], key: &NodeKey, name: Option<&str>, tags: &[String], timeout: Duration) -> Vec<PeerConfirmStatus> {
    let dials = entries.iter().map(|entry| confirm(entry, key, name, tags, timeout));
    futures_util::future::join_all(dials).await
}

async fn confirm_inner(entry: &RosterEntry, key: &NodeKey, name: Option<&str>, tags: &[String]) -> Result<PeerConfirmOutcome> {
    let address = entry.address.as_deref().context("roster entry carries no dial address")?;
    let pinned = tls::parse_address(address)?;
    anyhow::ensure!(
        aankh_protocol::hex::encode(&pinned.public_key) == entry.public_key,
        "peer dial address does not pin the roster key"
    );
    let mut ws = tls::connect(address, None).await?;
    let self_node_id = key.node_id();
    let mut seq = SeqState::default();
    let mut hello = Hello {
        protocol_version: PROTOCOL_VERSION,
        node_id: self_node_id.clone(),
        public_key: key.public_hex(),
        name: name.map(str::to_owned),
        tags: tags.to_vec(),
        viewer: false,
        signature: String::new(),
    };
    let signature = key.sign(&hello_sign_bytes(&hello));
    hello.signature = aankh_protocol::hex::encode(&signature.to_bytes());
    send_envelope(&mut ws, &envelope_for(PEER_EPOCH, &self_node_id, &mut seq, Message::Hello(hello))).await?;
    let Some(challenge_frame) = recv_envelope(&mut ws).await.context("peer closed before the challenge")? else {
        anyhow::bail!("peer closed before the challenge");
    };
    let nonce = match challenge_frame.payload {
        Message::Challenge(challenge) => challenge.nonce,
        Message::Refused(refused) => return Ok(PeerConfirmOutcome::Refused(refused.code)),
        other => anyhow::bail!("peer sent {other:?} instead of a challenge"),
    };
    let challenge_bytes = challenge_sign_bytes(&self_node_id, &nonce);
    let auth_signature = key.sign(&challenge_bytes);
    let auth = Message::Auth(Auth {
        signature: aankh_protocol::hex::encode(&auth_signature.to_bytes()),
    });
    send_envelope(&mut ws, &envelope_for(PEER_EPOCH, &self_node_id, &mut seq, auth)).await?;
    let Some(result) = recv_envelope(&mut ws).await.context("peer closed before the confirmation")? else {
        anyhow::bail!("peer closed before the confirmation");
    };
    match result.payload {
        Message::Confirmed => Ok(PeerConfirmOutcome::Confirmed),
        Message::Refused(refused) => Ok(PeerConfirmOutcome::Refused(refused.code)),
        other => anyhow::bail!("peer sent {other:?} instead of a confirmation"),
    }
}
