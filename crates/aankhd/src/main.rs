mod admin;
mod hitl;
mod install;
mod join;
mod keygen;
mod lab;
mod promote;
mod run;
mod storage;
mod workflow;

use anyhow::Context;

use clap::{Parser, Subcommand};

#[derive(Debug, Parser)]
#[command(name = "aankhd", version, about = "aankh node daemon", arg_required_else_help = true)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    #[command(about = "Run the daemon (service unit entry point)")]
    Run(run::Options),
    #[command(about = "Generate a node key without root for userspace operation")]
    Keygen(keygen::KeygenOptions),
    #[command(about = "Manage the aankhd system service")]
    Service {
        #[command(subcommand)]
        service: ServiceCommand,
    },
    #[command(about = "Admit a node's public key to the hub roster (run on the hub machine)")]
    Admit(admin::AdmitOptions),
    #[command(about = "Revoke a node from the hub roster (run on the hub machine)")]
    Revoke(admin::RevokeOptions),
    #[command(about = "List the hub roster")]
    Roster(admin::RosterOptions),
    #[command(
        about = "Manually register this node against a hub address: persist hub_address and register now, bypassing discovery (last-resort re-registration)"
    )]
    Join(join::JoinOptions),
    #[command(about = "Author the hub lab config: tier set and role mappings (run on the hub machine)")]
    Lab(lab::LabOptions),
    #[command(about = "Submit and inspect workflows on the hub (run on the hub machine)")]
    Workflow(workflow::WorkflowOptions),
    #[command(about = "List, show, resolve, and reframe HITL decisions on the hub (run on the hub machine)")]
    Hitl(hitl::HitlOptions),
    #[command(about = "Promote this machine to hub: acquire state, claim the current-hub record, and prepare serving (run on the target machine)")]
    Promote(promote::PromoteOptions),
    #[command(about = "Inspect the storage capability cache and purge run trees or weights (run on the storage machine)")]
    Storage(storage::StorageOptions),
}

#[derive(Debug, Subcommand)]
pub enum ServiceCommand {
    #[command(about = "Install aankhd as a system service (requires root)")]
    Install(install::Options),
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")))
        .init();
    match cli.command {
        Command::Run(args) => runtime()?.block_on(run::cmd(&args)),
        Command::Keygen(args) => keygen::cmd(&args),
        Command::Join(args) => runtime()?.block_on(join::cmd(&args)),
        Command::Admit(args) => runtime()?.block_on(admin::admit(&args)),
        Command::Revoke(args) => runtime()?.block_on(admin::revoke(&args)),
        Command::Roster(args) => admin::roster(&args),
        Command::Lab(args) => lab::cmd(&args),
        Command::Workflow(args) => workflow::cmd(&args),
        Command::Hitl(args) => hitl::cmd(&args),
        Command::Promote(args) => runtime()?.block_on(promote::cmd(&args)),
        Command::Storage(args) => storage::cmd(&args),
        Command::Service {
            service: ServiceCommand::Install(args),
        } => install::cmd(&args),
    }
}

fn runtime() -> anyhow::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread().enable_all().build().context("build tokio runtime")
}
