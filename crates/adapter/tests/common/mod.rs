use std::net::TcpListener;
use std::process::Stdio;
use std::time::Duration;
use std::time::Instant;

use anyhow::Context;
use anyhow::Result;
use tokio::process::Child;
use tokio::process::Command;

pub const ADAPTER_BIN: &str = env!("CARGO_BIN_EXE_aankh-adapter");
pub const FAKE_ENGINE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake_engine.py");
pub const PYTHON: &str = "python3";

pub fn free_port() -> Result<u16> {
    let listener = TcpListener::bind("127.0.0.1:0").context("bind probe port")?;
    let port = listener.local_addr().context("probe address")?.port();
    drop(listener);
    Ok(port)
}

pub struct FakeEngine {
    pub child: Child,
    pub port: u16,
}

impl FakeEngine {
    pub async fn spawn(args: &[&str]) -> Result<FakeEngine> {
        let port = free_port()?;
        let state_path = std::env::temp_dir().join(format!("aankh-fake-{}-{port}.json", std::process::id()));
        let _ = std::fs::remove_file(&state_path);
        let _ = std::fs::remove_file(format!("{}.terminated", state_path.display()));
        let mut command = Command::new(PYTHON);
        command
            .arg(FAKE_ENGINE)
            .arg("--config")
            .arg(format!("{}.cfg", state_path.display()))
            .arg("--port")
            .arg(port.to_string())
            .arg("--state")
            .arg(&state_path)
            .args(args)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        let child = command.spawn().context("spawn fake engine")?;
        let engine = FakeEngine { child, port };
        engine.wait_ready().await?;
        Ok(engine)
    }

    pub async fn wait_ready(&self) -> Result<()> {
        let deadline = Instant::now() + Duration::from_secs(15);
        let client = reqwest::Client::builder().no_proxy().build().context("build probe client")?;
        let url = format!("http://127.0.0.1:{}/health", self.port);
        loop {
            if let Ok(response) = client.get(&url).send().await
                && response.status().is_success()
            {
                return Ok(());
            }
            if Instant::now() >= deadline {
                anyhow::bail!("fake engine never became ready on port {}", self.port);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

impl Drop for FakeEngine {
    fn drop(&mut self) {
        if let Some(pid) = self.child.id() {
            let _ = self.child.start_kill();
            std::thread::spawn(move || {
                let raw = i32::try_from(pid).unwrap_or(i32::MAX);
                let _ = nix::sys::wait::waitpid(nix::unistd::Pid::from_raw(raw), None);
            });
        }
    }
}
