use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::Context;
use anyhow::Result;
use clap::Args;
use tracing::info;

use aankh_core::config;
use aankh_core::identity::NodeKey;
use aankh_core::promotion;
use aankh_core::roster::RosterStore;
use aankh_core::roster::db_path;
use aankh_core::wire;
use aankh_core::wire::admin::AdminOutcome;
use aankh_core::wire::admin::run_admin;
use aankh_protocol::derive_node_id;

use aankh_protocol::Admit;
use aankh_protocol::Message;
use aankh_protocol::Revoke;
use aankh_protocol::Role;

const CONFIRM_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Args)]
pub struct AdmitOptions {
    #[arg(long)]
    pub public_key: String,
    #[arg(long)]
    pub name: Option<String>,
    #[arg(long, value_delimiter = ',')]
    pub tags: Vec<String>,
    #[arg(long)]
    pub operator: bool,
    #[arg(long)]
    pub address: Option<String>,
    #[arg(long)]
    pub hub: Option<String>,
    #[arg(long, default_value = "/etc/aankh/aankh.toml")]
    pub config: PathBuf,
    #[arg(long, default_value = "/var/lib/aankh/node-key")]
    pub key_file: PathBuf,
}

#[derive(Debug, Args)]
pub struct RevokeOptions {
    #[arg(long)]
    pub node_id: String,
    #[arg(long)]
    pub hub: Option<String>,
    #[arg(long, default_value = "/etc/aankh/aankh.toml")]
    pub config: PathBuf,
    #[arg(long, default_value = "/var/lib/aankh/node-key")]
    pub key_file: PathBuf,
}

#[derive(Debug, Args)]
pub struct RosterOptions {
    #[arg(long, default_value = "/var/lib/aankh")]
    pub data_dir: PathBuf,
}

pub async fn admit(opts: &AdmitOptions) -> Result<()> {
    if let Some(address) = opts.address.as_deref() {
        wire::tls::parse_address(address).context("parse the node wire address")?;
    }
    let key = NodeKey::load(&opts.key_file).with_context(|| format!("load node key {}", opts.key_file.display()))?;
    let hub_address = resolve_hub_address(opts.hub.as_deref(), &opts.config, &key)?;
    let node_id = derive_node_id(&decode_public_key(&opts.public_key)?);
    let command = Message::Admit(Admit {
        public_key: opts.public_key.clone(),
        name: opts.name.clone(),
        tags: opts.tags.clone(),
        role: if opts.operator { Role::Operator } else { Role::Node },
        address: opts.address.clone(),
    });
    match run_admin(&hub_address, &key, command, &node_id, CONFIRM_TIMEOUT).await? {
        AdminOutcome::Confirmed(id) => {
            info!(node_id = %id, hub = %hub_address, name = ?opts.name, "node admitted to roster");
            Ok(())
        }
        AdminOutcome::Refused(code) => anyhow::bail!("hub refused admission: {code}"),
    }
}

pub async fn revoke(opts: &RevokeOptions) -> Result<()> {
    let key = NodeKey::load(&opts.key_file).with_context(|| format!("load node key {}", opts.key_file.display()))?;
    let hub_address = resolve_hub_address(opts.hub.as_deref(), &opts.config, &key)?;
    let command = Message::Revoke(Revoke { node_id: opts.node_id.clone() });
    match run_admin(&hub_address, &key, command, &opts.node_id, CONFIRM_TIMEOUT).await? {
        AdminOutcome::Confirmed(id) => {
            info!(node_id = %id, hub = %hub_address, "node revoked from roster");
            Ok(())
        }
        AdminOutcome::Refused(code) => anyhow::bail!("hub refused revocation: {code}"),
    }
}

pub fn roster(opts: &RosterOptions) -> Result<()> {
    let path = db_path(&opts.data_dir);
    let store = RosterStore::open(&path).with_context(|| format!("open roster db {}", path.display()))?;
    let entries = store.entries().context("read roster")?;
    if entries.is_empty() {
        info!(path = %path.display(), "roster is empty");
        return Ok(());
    }
    for entry in entries {
        info!(
            node_id = %entry.node_id,
            name = ?entry.name,
            tags = ?entry.tags,
            public_key = %entry.public_key,
            role = entry.role.as_str(),
            "roster entry"
        );
    }
    Ok(())
}

fn decode_public_key(text: &str) -> Result<[u8; 32]> {
    let bytes = aankh_protocol::hex::decode(text).context("public key must be hex")?;
    let fixed: [u8; 32] = bytes.try_into().map_err(|_| anyhow::anyhow!("public key must be 32 bytes (64 hex chars)"))?;
    Ok(fixed)
}

fn resolve_hub_address(explicit: Option<&str>, config_path: &Path, key: &NodeKey) -> Result<String> {
    if let Some(address) = explicit {
        return Ok(address.to_owned());
    }
    let config = config::load(config_path).with_context(|| format!("load {}", config_path.display()))?;
    let bind = config.hub.bind.as_deref().context("pass --hub, or configure [hub] bind on the hub machine")?;
    promotion::local_wire_address_for(bind, &key.public_hex())
}
