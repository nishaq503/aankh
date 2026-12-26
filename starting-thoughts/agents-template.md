# AGENTS.md — `aankh` Workspace Conventions

## Project Overview

`aankh` is a Rust workspace implementing a **Tauri v2 + Dioxus** desktop control plane (`aankh-desktop` + `aankh-ui`), embedded orchestration engine (`aankh-core`), Slack Socket Mode bridge (`aankh-slack`), shared wire protocol (`aankh-protocol`), and headless node telemetry/execution daemon (`aankhd`).

## Crate Boundaries & Compilation Targets (Strict Dependency Flow)

1. **`aankh-protocol`** (Leaf crate — zero internal dependencies; compiles for both native and `wasm32-unknown-unknown`)
   - Holds all wire messages (`WireMsg`), hardware telemetry structs (`NodeTelemetry`), orchestrator DAG specs (`RunSpec`), Tauri IPC payload DTOs, and human-in-the-loop payloads (`HitlPrompt`, `HitlResolution`).
   - **WASM Rule:** Must remain strictly `wasm32`-compatible. Never add `tokio`, `sqlx`, `sysinfo`, or `uuid/v4` to this crate.
2. **`aankh-core`** (Depends only on `aankh-protocol`; native target)
   - Owns the SQLite database (`sqlx`), node registry, hardware-aware model router, orchestrator state machine, and persistent approval queue for blocking HITL decisions.
   - Emits structured domain events over `tokio::sync::broadcast` so both `aankh-desktop` (Tauri IPC events) and `aankh-slack` stay synchronized.
3. **`aankh-slack`** (Depends only on `aankh-protocol` and `aankh-core`; native target)
   - Implements outbound Slack Socket Mode WebSocket handling, Block Kit approval card rendering, and thread-to-`RunId` mapping.
   - Never imports UI/Tauri crates or accesses SQLite directly; always interacts via `aankh-core` commands and event streams.
4. **`aankh-ui`** (Depends only on `aankh-protocol`; compiles to `wasm32-unknown-unknown` via Dioxus 0.7)
   - Renders the desktop dashboard, node telemetry cards, live agent DAG viewer, and HITL approval modals inside Tauri's webview.
   - Communicates with `aankh-desktop` exclusively via typed Tauri `invoke` commands and event listeners using `aankh-protocol` DTOs.
   - Styling must consume CSS custom properties from `tokens.css` (`--bg-canvas`, `--accent-primary`, `--accent-secondary`, etc.) for automatic light/dark parity.
5. **`aankh-desktop`** (Depends on `aankh-protocol`, `aankh-core`, `aankh-slack`; native target)
   - Tauri v2 native shell hosting the system tray icon, OS notifications (`tauri-plugin-notification`), Tauri IPC command handlers, and background `aankh-core` + `aankh-slack` tasks.
   - **Tray Persistence Rule:** Intercept `tauri::WindowEvent::CloseRequested` on the main window to hide the window to the system tray rather than exiting the process, keeping active worker tunnels and agent runs alive.
6. **`aankhd`** (Depends only on `aankh-protocol`; native target)
   - Single-binary worker daemon deployed on headless Linux and macOS nodes.
   - **Headless Isolation Rule:** Never add `tauri`, `dioxus`, or GUI dependencies to `aankhd`. It must compile cleanly on minimal headless Linux servers without GTK/WebKit system libraries.

## Coding Standards

- **Error Handling:** Use `thiserror` for typed domain errors in `aankh-protocol`, `aankh-core`, and `aankh-slack`; use `anyhow` only at binary entrypoints (`aankhd`, `aankh-desktop`).
- **No Panics in Library/Daemon Code:** `unwrap()`, `expect()`, `panic!()`, and `dbg!()` are denied via workspace Clippy lints. Propagate errors cleanly with `?` and structured `tracing` fields.
- **HITL Persistence Rule:** Every blocking agent decision must be persisted to SQLite _before_ emitting the Slack Block Kit card or Tauri UI event so approvals survive hub restarts.
- **Single-Human Slack Security:** Verify incoming Slack `user_id` against the configured `allowed_user_id` before executing slash commands, spawning runs, or resolving HITL cards.

## Definition of Done (Full DoD Before Reporting)

Run all checks from the workspace root before finishing any task:

1. `cargo fmt --all --check`
2. `cargo clippy --workspace --all-targets -- -D warnings`
3. `cargo check -p aankh-ui --target wasm32-unknown-unknown`
4. `cargo nextest run --workspace` (or `cargo test --workspace` if `nextest` is unavailable)
