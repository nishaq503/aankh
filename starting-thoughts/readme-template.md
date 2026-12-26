<div align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="./assets/aankh-logo-dark.png" />
    <source media="(prefers-color-scheme: light)" srcset="./assets/aankh-logo-light.png" />
    <img alt="aankh logo" src="./assets/aankh-logo.svg" width="220" />
  </picture>

  <h1>aankh</h1>

  <p>
    <strong>Desktop control plane, node daemon &amp; Slack bridge for homelab LLM orchestration</strong>
  </p>

  <p>
    <em>Pronounced "aankh" (Urdu/Hindi for "eye")</em>
  </p>

  <p>
    <a href="#features">Features</a> •
    <a href="#architecture">Architecture</a> •
    <a href="#development">Development</a> •
    <a href="#quick-start">Quick Start</a> •
    <a href="#slack-integration">Slack Integration</a> •
    <a href="#configuration">Configuration</a>
  </p>
</div>

---

## Overview

**aankh** is a Rust-powered desktop control plane for monitoring your homelab compute nodes and orchestrating multi-agent workflows backed by local LLMs (`llama.cpp`, `SGLang`, `vLLM`, `Ollama`, `LM Studio`, `MLX`).

Run the **aankh desktop app** (built with **Tauri v2 + Dioxus**) on your primary workstation or hub machine, pair your Linux GPU rigs and macOS boxes via the lightweight **`aankhd` daemon**, and manage agent runs from either the native desktop cockpit or your **single-human Slack workspace**.

## Features

- **Tauri v2 + Dioxus Desktop Cockpit:** Low-overhead native desktop app with system tray persistence—closing the window keeps the control plane, worker tunnels, and Slack bridge active in the background.
- **Unified Node & Inference Telemetry:** Real-time visibility into GPU VRAM, macOS unified memory pressure, active inference slots, KV-cache utilization, and token throughput (`tok/s`).
- **Lightweight Node Daemon (`aankhd`):** Single static binary for Linux (`x86_64`/`aarch64`) and macOS (`aarch64`) that streams hardware telemetry and executes routed inference or sandboxed tool tasks over LAN or Tailscale.
- **Single-Human Slack Workspace Bridge (Socket Mode):**
  - Spin up new orchestrator runs via `/aankh` or `@aankh` mentions in `#aankh-control`.
  - Stream sub-agent progress and artifacts into isolated per-run Slack threads.
  - Resolve **blocking agent decisions** (approvals, clarifications, escalations) from mobile or desktop via interactive Block Kit cards and thread replies.
- **Hardware-Aware Routing:** Automatically dispatches heavy orchestrator models to high-VRAM/unified-memory nodes and fast worker sub-agents to open GPU slots.

## Architecture

```text
  ┌─────────────────────────┐          ┌──────────────────────────────────────────┐
  │  Single-Human Slack     │          │   aankh Desktop App (Tauri v2 + Dioxus)  │
  │  Workspace              │◄────────►│  • aankh-ui (Dioxus WASM Cockpit)        │
  │  • Spawn orchestrators  │  Socket  │  • aankh-core (Router, DAG & SQLite)     │
  │  • Thread run logs      │   Mode   │  • aankh-slack (Socket Mode Bridge)      │
  │  • Blocking HITL cards  │          └────────────────────┬─────────────────────┘
  └─────────────────────────┘                               │ Outbound WebSocket / gRPC
                                    ┌───────────────────────┼───────────────────────┐
                                    ▼                       ▼                       ▼
                     ┌──────────────────────────┐ ┌─────────────────────┐ ┌─────────────────────┐
                     │   Node 1 (macOS Studio)  │ │  Node 2 (Linux Rig) │ │  Node 3 (Worker)    │
                     │  aankhd • MLX / LMStudio │ │  aankhd • SGLang    │ │  aankhd • Sandbox   │
                     │  64GB Unified Memory     │ │  NVIDIA GPU VRAM    │ │  Git / Cargo / CLI  │
                     └──────────────────────────┘ └─────────────────────┘ └─────────────────────┘
```

### Workspace Crates

| Crate            | Target        | Role                                                                               |
| :--------------- | :------------ | :--------------------------------------------------------------------------------- |
| `aankh-protocol` | Native + WASM | Shared wire messages (`WireMsg`), telemetry DTOs, and HITL decision payloads       |
| `aankh-core`     | Native        | Control-plane engine, SQLite persistence (`sqlx`), DAG scheduler, and model router |
| `aankh-slack`    | Native        | Outbound Slack Socket Mode WebSocket client, Block Kit cards, and thread mapper    |
| `aankh-ui`       | `wasm32`      | Dioxus 0.7 frontend rendered inside the Tauri webview                              |
| `aankh-desktop`  | Native        | Tauri v2 desktop host, system tray lifecycle, native notifications, and IPC bridge |
| `aankhd`         | Native        | Headless worker daemon deployed on compute nodes                                   |

## Development

### Prerequisites

- Rust toolchain (Edition 2024) + `wasm32-unknown-unknown` target (`rustup target add wasm32-unknown-unknown`)
- [Dioxus CLI](https://dioxuslabs.com) (`cargo install dioxus-cli`)
- [Tauri CLI v2](https://tauri.app) (`cargo install tauri-cli --version "^2.0"`)

### Running Locally

```bash
# Run the Tauri v2 + Dioxus desktop hub in dev mode
cargo tauri dev

# Build and run the headless node daemon
cargo run -p aankhd -- join http://127.0.0.1:8420 --token dev-token
```

## Quick Start

### 1. Launch the Desktop Hub (`aankh`)

Start the `aankh` desktop app on your hub machine. The embedded coordinator listens for worker daemons on port `8420` by default and stays active in your system tray when minimized or closed.

### 2. Connect Worker Nodes (`aankhd`)

Install the `aankhd` binary on each compute node in your homelab and pair it with your hub over LAN or Tailscale:

```bash
# Install the node daemon
cargo install aankhd

# Connect to the desktop hub
aankhd join http://ts.net --token <YOUR_CLUSTER_TOKEN>

# Or install as a background systemd / launchd service
sudo aankhd service install --hub http://ts.net --token <YOUR_CLUSTER_TOKEN>
```

## Slack Integration

`aankh` uses **Slack Socket Mode**, meaning your hub connects outbound to Slack over WebSockets—no public IP, reverse proxy, or open firewall ports required.

1. Create a free single-user Slack workspace and a new Slack App from [`slack-manifest.json`](./slack-manifest.json).
2. Enable **Socket Mode** to generate an App-Level Token (`xapp-...`) and install the app to get a Bot Token (`xoxb-...`).
3. Configure both tokens in **aankh Desktop → Settings → Slack** (or `aankh.toml`).

## Configuration

```toml
[hub]
bind = "0.0.0.0:8420"
auth_token_env = "AANKH_CLUSTER_TOKEN"

[slack]
enabled = true
app_token_env = "AANKH_SLACK_APP_TOKEN"   # xapp-...
bot_token_env = "AANKH_SLACK_BOT_TOKEN"   # xoxb-...
allowed_user_id = "U0123456789"
control_channel = "aankh-control"
notify_on_blocking_decision = true

[[nodes]]
name = "mac-book-hub"
address = "local"
tags = ["mlx", "lm-studio", "unified-memory"]

[[nodes]]
name = "linux-gpu-node"
address = "http://100.64.0.12:8421"
tags = ["sglang", "cuda", "sandbox"]
```

## License

MIT OR Apache-2.0
