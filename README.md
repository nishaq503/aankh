<p align="center">
  <img src="starting-thoughts/aankh-logo.svg" alt="aankh logo" width="240">
</p>

# aankh

[![CI](https://github.com/nishaq503/aankh/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/nishaq503/aankh/actions/workflows/ci.yml)
[![Rust edition 2024](https://img.shields.io/badge/Rust-2024%20edition-orange?logo=rust)](https://doc.rust-lang.org/edition-guide/rust-2024/index.html)
[![Tauri 2](https://img.shields.io/badge/Tauri-2-24C8DB?logo=tauri)](https://v2.tauri.app/)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue)](Cargo.toml)

aankh is a homelab control plane for local LLM inference. It monitors compute nodes and runs multi-agent workflows across the inference engines on those nodes. A headless daemon runs on each machine; a desktop cockpit connects to the hub for monitoring and operations.

The name means "eye" in Urdu and Hindi. The project is implemented in Rust, with a Tauri desktop application and a static HTML, CSS, and JavaScript frontend.

## What it does

- Collects node and engine telemetry, with local storage and delivery to the hub.
- Supervises inference engines through adapter processes, either starting an engine or attaching to an existing one.
- Authors and runs workflows with dependencies, branches, loops, and human decisions.
- Routes work using model roles, engine availability, and reported resource headroom.
- Provides a desktop cockpit for nodes, workflows, runs, decisions, and lab configuration.
- Maintains a node roster, a durable outbox, storage-backed hub state, and operator-initiated hub promotion.

The adapter registry includes profiles for basalt, Ollama, llama.cpp, vLLM, SGLang, LM Studio, MLX, and a generic interface. Capabilities differ by profile: LM Studio and the generic profile attach to a running engine, and some profiles use pinned models instead of runtime model loading. See the [adapter profiles](crates/adapter/src/profiles/) and [engine contract](docs/adr/0004-engine-adapter-contract.md).

## Status and limitations

The repository contains the daemon, adapter, workflow engine, and cockpit. The [starting thoughts](starting-thoughts/) describe the original proposal; where they differ from the implementation, the code is authoritative. In particular, the Slack bridge is deferred, and the cockpit uses a static frontend rather than Dioxus.

The project still needs real-engine conformance and multi-machine validation. The adapter tests use a fake engine, and the release pipelines require validation. Unsaved cockpit workflows live in memory, and the hub address must be entered on each launch. See [future work](docs/future-works.md) for limitations and open work.

## Architecture

Every node runs `aankhd`. A node can also provide storage or hold the hub capability. The hub coordinates workflows and maintains cluster state; storage holds artifacts and hub state used during promotion. The cockpit connects to the hub with its own node identity.

| Component                                  | Purpose                                                            |
| ------------------------------------------ | ------------------------------------------------------------------ |
| [`aankhd`](crates/aankhd/)                 | Headless node daemon and operator CLI                              |
| [`aankh-core`](crates/aankh-core/)         | Supervision, telemetry, routing, workflows, storage, and hub state |
| [`aankh-protocol`](crates/aankh-protocol/) | Shared wire messages and data types                                |
| [`aankh-adapter`](crates/adapter/)         | Engine-specific profiles and loopback adapter service              |
| [`cockpit`](crates/cockpit/)               | Tauri desktop application                                          |

Node connections use TLS with pinned public keys. An operator admits and revokes node identities; hub promotion is an explicit operation. See the [wire and identity decision](docs/adr/0003-wire-transport-identity.md) and [promotion decision](docs/adr/0002-hub-promotion-handoff.md).

## Build from source

Use a Rust toolchain supporting edition 2024. The repository's [CI configuration](.github/workflows/ci.yml) uses Rust 1.100. On Linux, building the cockpit also requires the Tauri system dependencies; CI lists the Ubuntu packages in the same file.

Build the daemon and its adapter together so the supervisor can find the adapter alongside the daemon:

```sh
cargo build --locked -p aankhd --bins
./target/debug/aankhd --help
```

Build the desktop application separately:

```sh
cargo build --locked -p cockpit --bin aankh-cockpit
./target/debug/aankh-cockpit
```

The cockpit requires a graphical desktop. Its frontend is included in the repository; building it does not require an npm frontend build.

## Operating a cluster

`aankhd` supports Linux and macOS service installation. The installer requires root, creates a dedicated service user and node key, writes initial configuration, and starts the service. Inspect the options before installation:

```sh
./target/debug/aankhd service install --help
```

The installer requires a storage address. Configure the storage and hub capabilities, promote a hub, and admit the other node and cockpit keys before using the cluster. Storage can be colocated with the hub. Addresses use pinned public keys, rather than the cluster-token scheme in the original proposal.

Root is not required to generate a node key: `aankhd keygen --key-file <path>` writes a mode-0600 key file, refuses to overwrite an existing key, and reports the public-key hex to capture for `aankhd admit --public-key` on the hub machine. Use the same path for `aankhd run --key-file`.

The service configuration is `/etc/aankh/aankh.toml`, secrets are read from `/etc/aankh/aankh.env`, and the default node key and data directory are under `/var/lib/aankh`. Configuration changes apply on restart. The daemon's [`run` options](crates/aankhd/src/run.rs) allow these paths to be overridden, and the [configuration definitions](crates/aankh-core/src/config.rs) describe the accepted fields.

Use `aankhd --help` and each subcommand's `--help` for operations including `admit`, `revoke`, `roster`, `lab`, `workflow`, `hitl`, `promote`, and `storage`. In the cockpit, enter the hub's pinned address and admit the public key shown by the application. Model files and spawned engines must be accessible to the service user.

## Documentation

- [Glossary](GLOSSARY.md): project terminology.
- [Architecture decisions](docs/adr/): design decisions for the daemon, workflows, telemetry, and storage.
- [Future work](docs/future-works.md): known limitations and deferred work.
- [Release runbook](docs/release-runbook.md): release workflow and packaging configuration.
- [Starting thoughts](starting-thoughts/): original project proposal and assets.

## License

The workspace declares `MIT OR Apache-2.0` in its [package metadata](Cargo.toml).
