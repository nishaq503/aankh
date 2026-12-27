use std::net::TcpListener;
use std::process::Stdio;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;
use std::time::Instant;

use anyhow::Context;
use anyhow::Result;
use tokio::process::Child;
use tokio::process::Command;

pub const ADAPTER_BIN: &str = env!("CARGO_BIN_EXE_aankh-adapter");
pub const FAKE_ENGINE: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake_engine.py");
pub const PYTHON: &str = "python3";

static NEXT_FAKE_ENGINE: AtomicU64 = AtomicU64::new(0);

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
        let id = NEXT_FAKE_ENGINE.fetch_add(1, Ordering::Relaxed);
        let state_path = std::env::temp_dir().join(format!("aankh-fake-{}-{id}.json", std::process::id()));
        let _ = std::fs::remove_file(&state_path);
        let _ = std::fs::remove_file(format!("{}.terminated", state_path.display()));
        let mut command = Command::new(PYTHON);
        command
            .arg(FAKE_ENGINE)
            .arg("--config")
            .arg(format!("{}.cfg", state_path.display()))
            .arg("--port")
            .arg("0")
            .env_remove("OLLAMA_HOST")
            .arg("--state")
            .arg(&state_path)
            .args(args)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        let mut child = command.spawn().context("spawn fake engine")?;
        let pid = child.id().context("fake engine has no pid")?;
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if let Some(status) = child.try_wait().context("check fake engine")? {
                anyhow::bail!("fake engine exited before readiness: {status}");
            }
            if let Ok(contents) = std::fs::read(&state_path)
                && let Ok(state) = serde_json::from_slice::<serde_json::Value>(&contents)
                && state.get("pid").and_then(serde_json::Value::as_u64) == Some(u64::from(pid))
                && let Some(port) = state.get("port").and_then(serde_json::Value::as_u64).and_then(|port| u16::try_from(port).ok())
                && port != 0
            {
                return Ok(FakeEngine { child, port });
            }
            if Instant::now() >= deadline {
                anyhow::bail!("fake engine never reported its bound port");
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
