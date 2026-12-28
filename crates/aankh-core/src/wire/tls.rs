use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use anyhow::Result;
use anyhow::bail;
use tokio::net::TcpStream;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls;
use tokio_rustls::rustls::client::danger::HandshakeSignatureValid;
use tokio_rustls::rustls::client::danger::ServerCertVerified;
use tokio_rustls::rustls::client::danger::ServerCertVerifier;
use tokio_rustls::rustls::crypto::CryptoProvider;
use tokio_rustls::rustls::crypto::aws_lc_rs::default_provider;
use tokio_rustls::rustls::pki_types::CertificateDer;
use tokio_rustls::rustls::pki_types::PrivateKeyDer;
use tokio_rustls::rustls::pki_types::PrivatePkcs8KeyDer;
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::rustls::pki_types::SubjectPublicKeyInfoDer;
use tokio_rustls::rustls::pki_types::UnixTime;
use tokio_rustls::rustls::server::AlwaysResolvesServerRawPublicKeys;
use tokio_rustls::rustls::sign::CertifiedKey;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::accept_async_with_config;
use tokio_tungstenite::client_async_with_config;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;

use crate::identity::NodeKey;

pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

const SCHEME: &str = "wss://";
const PKCS8_PREFIX: [u8; 16] = [0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22, 0x04, 0x20];
const SPKI_PREFIX: [u8; 12] = [0x30, 0x2a, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x03, 0x21, 0x00];

pub type ClientStream = WebSocketStream<tokio_rustls::client::TlsStream<TcpStream>>;
pub type ServerStream = WebSocketStream<tokio_rustls::server::TlsStream<TcpStream>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Address<'a> {
    pub authority: &'a str,
    pub public_key: [u8; 32],
}

pub fn format_address(authority: &str, public_key_hex: &str) -> String {
    format!("{SCHEME}{authority}#{public_key_hex}")
}

pub fn parse_address(address: &str) -> Result<Address<'_>> {
    let rest = address
        .strip_prefix(SCHEME)
        .with_context(|| format!("address {address} must be {SCHEME}host:port#<server public key>"))?;
    let (authority, key_hex) = rest
        .split_once('#')
        .with_context(|| format!("address {address} does not pin the server public key"))?;
    let public_key = aankh_protocol::hex::decode(key_hex)
        .ok()
        .and_then(|bytes| <[u8; 32]>::try_from(bytes).ok())
        .with_context(|| format!("address {address} pins a malformed public key"))?;
    Ok(Address {
        authority: authority.trim_end_matches('/'),
        public_key,
    })
}

pub fn validate_authority(authority: &str) -> Result<()> {
    server_name(authority).map(|_| ())
}

fn server_name(authority: &str) -> Result<ServerName<'static>> {
    let (host, port) = authority.rsplit_once(':').context("address must carry a port")?;
    if !port.bytes().all(|byte| byte.is_ascii_digit()) {
        bail!("address has an invalid port");
    }
    let port: u16 = port.parse().context("address has an invalid port")?;
    if port == 0 {
        bail!("address has an invalid port");
    }
    let host = if let Some(ip) = host.strip_prefix('[').and_then(|host| host.strip_suffix(']')) {
        ip.parse::<std::net::Ipv6Addr>().context("invalid IPv6 host")?;
        ip
    } else {
        if host.contains([':', '[', ']']) {
            bail!("invalid host");
        }
        host
    };
    ServerName::try_from(host.to_owned()).context("invalid host name")
}

fn spki(public_key: &[u8; 32]) -> Vec<u8> {
    [SPKI_PREFIX.as_slice(), public_key].concat()
}

fn provider() -> Arc<CryptoProvider> {
    Arc::new(default_provider())
}

pub fn acceptor(key: &NodeKey) -> Result<TlsAcceptor> {
    let provider = provider();
    let pkcs8 = [PKCS8_PREFIX.as_slice(), &key.seed()].concat();
    let signing = provider
        .key_provider
        .load_private_key(PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(pkcs8)))
        .context("load the node key for TLS")?;
    let certified = CertifiedKey::new(vec![CertificateDer::from(spki(&key.public_bytes()))], signing);
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .context("select TLS 1.3")?
        .with_no_client_auth()
        .with_cert_resolver(Arc::new(AlwaysResolvesServerRawPublicKeys::new(Arc::new(certified))));
    Ok(TlsAcceptor::from(Arc::new(config)))
}

pub async fn accept(acceptor: &TlsAcceptor, stream: TcpStream, config: Option<WebSocketConfig>) -> Result<ServerStream> {
    let tls = acceptor.accept(stream).await.context("tls accept")?;
    accept_async_with_config(tls, config).await.context("websocket accept")
}

pub async fn connect(address: &str, config: Option<WebSocketConfig>) -> Result<ClientStream> {
    let target = parse_address(address)?;
    let name = server_name(target.authority)?;
    let provider = provider();
    let verifier = PinnedKey {
        spki: spki(&target.public_key),
        provider: Arc::clone(&provider),
    };
    let tls_config = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .context("select TLS 1.3")?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(verifier))
        .with_no_client_auth();
    let tcp = TcpStream::connect(target.authority).await.context("tcp connect")?;
    let tls = TlsConnector::from(Arc::new(tls_config))
        .connect(name, tcp)
        .await
        .context("authenticate the server")?;
    let url = format!("ws://{}/", target.authority);
    let (ws, _response) = client_async_with_config(url, tls, config).await.context("websocket connect")?;
    Ok(ws)
}

#[derive(Debug)]
struct PinnedKey {
    spki: Vec<u8>,
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for PinnedKey {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        if end_entity.as_ref() == self.spki.as_slice() {
            Ok(ServerCertVerified::assertion())
        } else {
            Err(rustls::Error::General("server key does not match the pinned key".to_owned()))
        }
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Err(rustls::Error::General("TLS 1.2 is not supported".to_owned()))
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature_with_raw_key(
            message,
            &SubjectPublicKeyInfoDer::from(cert.as_ref()),
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.provider.signature_verification_algorithms.supported_schemes()
    }

    fn requires_raw_public_keys(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::validate_authority;

    #[test]
    fn storage_authority_accepts_tls_dns_and_ip_hosts() {
        for authority in ["node_name.local:8420", "127.0.0.1:8420", "[::1]:8420"] {
            assert!(validate_authority(authority).is_ok(), "rejected {authority}");
        }
    }

    #[test]
    fn storage_authority_rejects_addresses_that_cannot_connect() {
        for authority in [
            "storage",
            "storage:",
            "storage:0",
            "storage:+8420",
            "storage:65536",
            ":8420",
            "999.999.999.999:8420",
            "::1:8420",
            "[::1:8420",
            "[storage]:8420",
            "user@storage:8420",
            "storage/path:8420",
            "storage?query:8420",
            "storage:8420/path",
            "storage:8420?query",
        ] {
            assert!(validate_authority(authority).is_err(), "accepted {authority}");
        }
    }
}
