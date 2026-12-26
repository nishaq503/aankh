use std::path::PathBuf;

use anyhow::Context;
use anyhow::Result;
use clap::Args;
use tracing::info;

use aankh_core::config;
use aankh_core::identity::NodeKey;
use aankh_core::secrets;

#[derive(Debug, Args)]
pub struct Options {
    #[arg(long, default_value = "/etc/aankh/aankh.toml")]
    pub config: PathBuf,
    #[arg(long, default_value = "/etc/aankh/aankh.env")]
    pub env_file: PathBuf,
    #[arg(long, default_value = "/var/lib/aankh/node-key")]
    pub key_file: PathBuf,
}

pub fn cmd(args: &Options) -> Result<()> {
    let config = config::load(&args.config).with_context(|| format!("load {}", args.config.display()))?;
    let env_secrets = secrets::load(&args.env_file).with_context(|| format!("load {}", args.env_file.display()))?;
    let node_key = NodeKey::load(&args.key_file).with_context(|| format!("load node key {}", args.key_file.display()))?;
    info!(
        storage = %config.node.storage,
        name = ?config.node.name,
        public_key = %node_key.public_hex(),
        secrets_loaded = env_secrets.len(),
        "aankhd ready"
    );
    std::thread::park();
    Ok(())
}
