use std::path::PathBuf;

use anyhow::Context;
use anyhow::Result;
use clap::Args;
use tracing::info;

use aankh_core::config;
use aankh_core::identity::NodeKey;
use aankh_core::promotion;
use aankh_core::promotion::PromoteRequest;

#[derive(Debug, Args)]
pub struct PromoteOptions {
    #[arg(long)]
    pub old_hub: Option<String>,
    #[arg(long)]
    pub address: Option<String>,
    #[arg(long)]
    pub storage: Option<String>,
    #[arg(long, default_value = "/etc/aankh/aankh.toml")]
    pub config: PathBuf,
    #[arg(long, default_value = "/var/lib/aankh/node-key")]
    pub key_file: PathBuf,
    #[arg(long, default_value = "/var/lib/aankh")]
    pub data_dir: PathBuf,
}

pub async fn cmd(opts: &PromoteOptions) -> Result<()> {
    let config = config::load(&opts.config).with_context(|| format!("load {}", opts.config.display()))?;
    let key = NodeKey::load(&opts.key_file).with_context(|| format!("load node key {}", opts.key_file.display()))?;
    std::fs::create_dir_all(&opts.data_dir).with_context(|| format!("create data dir {}", opts.data_dir.display()))?;
    let storage = opts.storage.clone().unwrap_or_else(|| config.node.storage.clone());
    let hub_address = if let Some(address) = opts.address.as_deref() {
        address.to_owned()
    } else {
        let bind = config.hub.bind.as_deref().context("pass --address, or configure [hub] bind on this machine")?;
        promotion::wire_address_for(bind, config.hub.advertise.as_deref(), &key.public_hex())?
    };
    anyhow::ensure!(
        aankh_core::wire::tls::parse_address(&hub_address)?.public_key == key.public_bytes(),
        "--address must pin this machine's public key {}",
        key.public_hex()
    );
    let report = promotion::promote(PromoteRequest {
        old_hub: opts.old_hub.as_deref(),
        storage: &storage,
        hub_address: &hub_address,
        data_dir: &opts.data_dir,
        key: &key,
    })
    .await?;
    info!(
        channel = ?report.channel,
        epoch = report.epoch,
        record_published = report.record_published,
        address = %hub_address,
        "promotion complete; aankhd run now serves as hub"
    );
    Ok(())
}
