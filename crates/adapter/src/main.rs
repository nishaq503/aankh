mod profiles;
mod server;
mod shared;

use std::process::ExitCode;

use adapter::contract::EngineProfile;
use adapter::contract::EngineSpec;
use adapter::contract::TOKEN_ENV;
use anyhow::Context;

const EXIT_PERMANENT: u8 = 3;

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")))
        .init();

    let token = match std::env::var(TOKEN_ENV) {
        Ok(token) if !token.is_empty() => token,
        _ => {
            tracing::error!("{TOKEN_ENV} is not set; the loopback bearer token is env-injected, never argv");
            return ExitCode::from(EXIT_PERMANENT);
        }
    };

    let mut line = String::new();
    let mut stdin = tokio::io::BufReader::new(tokio::io::stdin());
    let read = tokio::io::AsyncBufReadExt::read_line(&mut stdin, &mut line).await;
    if let Err(error) = read {
        tracing::error!("read spec from stdin: {error}");
        return ExitCode::from(EXIT_PERMANENT);
    }
    let spec: EngineSpec = match serde_json::from_str(line.trim()) {
        Ok(spec) => spec,
        Err(error) => {
            tracing::error!("spec line is not valid JSON: {error}");
            return ExitCode::from(EXIT_PERMANENT);
        }
    };
    if let Err(error) = spec.validate() {
        tracing::error!("invalid spec: {error}");
        return ExitCode::from(EXIT_PERMANENT);
    }

    let Some(profile) = EngineProfile::from_name(&spec.profile) else {
        let known: Vec<&str> = EngineProfile::ALL.iter().map(|profile| profile.name()).collect();
        tracing::error!("unknown engine profile {:?}; the bundled registry serves {known:?}", spec.profile);
        return ExitCode::from(EXIT_PERMANENT);
    };
    shared::run(profile, &spec, &token).await
}

pub(crate) async fn write_handshake(handshake: &adapter::contract::Handshake) -> anyhow::Result<()> {
    use tokio::io::AsyncWriteExt;
    let line = handshake.to_line().context("serialize handshake")?;
    let mut stdout = tokio::io::stdout();
    stdout.write_all(line.as_bytes()).await.context("write handshake")?;
    stdout.flush().await.context("flush handshake")
}
