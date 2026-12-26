mod install;
mod run;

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
    #[command(about = "Manage the aankhd system service")]
    Service {
        #[command(subcommand)]
        service: ServiceCommand,
    },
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
        Command::Run(args) => {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .context("build tokio runtime")?;
            runtime.block_on(run::cmd(&args))
        }
        Command::Service {
            service: ServiceCommand::Install(args),
        } => install::cmd(&args),
    }
}
