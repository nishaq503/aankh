# aankh v0.1 build plan

Handoff artifact for implementation sessions. Decision record: [Decide: v0.1 build sequence and milestone cut](https://github.com/nishaq503/aankh/issues/14) · Map: [Map: aankh v0.1](https://github.com/nishaq503/aankh/issues/1). This plan rests on ADRs 0001–0010 and GLOSSARY.md.

## Shape

Four phases — daemon → protocol → core → cockpit — cut into session-sized milestones (one ~100K-token implementation session each), each ending demoable. M6 and M12 may split further at implementation time.

## Milestones

### Phase 1 — daemon

| ID  | Milestone     | Scope                                                                                                                                                                                                                                                                      | Demo                                                  |
| --- | ------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------- |
| M1  | Scaffold      | Workspace root + stub crates (aankh-protocol, aankh-core, aankhd, adapter, cockpit); ci.yml (lint, fmt, clippy, nextest, headless-isolation check); `aankh.toml` parsing; Node keygen at install; service install (systemd unit / LaunchDaemon, dedicated `aankh` user)    | `aankhd` installed as a service, config + key present |
| M2  | Node baseline | Supervisor OS probes (NVML on Linux; pressure + unified memory + swap on macOS); bundled adapter binary + first engine profile (spawn + attach, stdio handshake + loopback HTTP contract); normalized engine record; telemetry to local SQLite (raw / rollup / high-water) | Real engine supervised, metrics queryable             |

### Phase 2 — protocol

| ID  | Milestone       | Scope                                                                                                                                                                                                                       | Demo                                                                           |
| --- | --------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------ |
| M3  | Wire + identity | Wire envelope (epoch, node_id, seq, high-water acks); ed25519 challenge-response; Introduction / Roster propagation + revocation (CLI-driven until the cockpit exists); hub↔daemon channel; un-admitted keys discovery-only | Handshake + roster between two machines                                        |
| M4  | Outbox + push   | Outbox (quotas, group-commit); durable acks; telemetry push (5 s default) + node-driven backfill; epoch enforcement on every channel                                                                                        | Two Nodes, telemetry flowing to a Hub-role aankhd, stale epoch rejected loudly |

### Phase 3 — core

| ID  | Milestone                       | Scope                                                                                                                                                                                                                                                    | Demo                                                         |
| --- | ------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------ |
| M5  | Hub state: registry + telemetry | Node registry; telemetry store (tiered retention, rollups, persistent high-water); Lab config (tier set, Role mappings, footprint hints) in the hub state DB                                                                                             | Hub holds registry, telemetry, Lab config                    |
| M6  | Run engine                      | Workflow model (Dependencies hard/soft + minimums, Loopback edges, Branch edges, Iteration budgets); Crystallization; 8-state Run machine; retries (default 3, any eligible Node); worker-pool instantiation; reconcile-on-restart via outbox redelivery | Authored workflow with a loop + branch runs headless         |
| M7  | HITL + recovery                 | HITL queue; Cascade recovery (cancel / re-run / force-proceed / edit); Reframing; runtime requests; one-shot retry-tier override                                                                                                                         | Unmet minimum skips, pauses for a recovery decision, resumes |
| M8  | Router                          | Model role resolution; strict top-candidate mapping; dynamic dispatch (filter: epoch / serve-load / memory-fit / cap; score: residency → headroom → pressure → load); hub-triggered loads; Queued + reason; hard pins; tags display-only                 | Step lands on the right Node/Engine by role                  |
| M9  | Promotion + handoff             | Promotion (acquire → swap → demote); handoff channels (direct default, storage fallback, Node-outbox last resort); hub→storage replication; epoch bump                                                                                                   | Promotion between two machines with state handoff            |
| M10 | Storage capability              | Registry + Source spec resolution; weight-cache LRU tiers (upload-on-use, native registry pull); eviction floor + in-use pins; Run artifacts + provenance run-tree (outbox-backed); human purge + disk-pressure prompt                                   | Weights flow toward the cluster; provenance lands on storage |

### Phase 4 — cockpit

| ID  | Milestone                 | Scope                                                                                                                                                                                           | Demo                                                |
| --- | ------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------- |
| M11 | Cockpit shell + telemetry | UI stack decision; Tauri host scaffold (pure UI client over the wire); telemetry cards + sparklines; Node gauges with high-water ticks                                                          | Live telemetry in the cockpit                       |
| M12 | Workflow editor           | Free canvas per the prototype (drag / wire / inspector, wheel zoom + boxes that open up, named ports, orange loop edges); edge popover (hard/soft + minimum); production edge-routing algorithm | Author the M6 workflow in the UI                    |
| M13 | Run viewer + HITL         | Runs list (CompletedWithFailures visually distinct); live DAG viewer (state colors, cascade highlight, step panel); HITL queue + modal (exchange thread, in-place Reframe, recovery choices)    | Watch a Run and resolve its HITL decision in the UI |
| M14 | Operator surfaces         | Lab config editor; Introduction / revocation UI; Promotion flow; alert set (join failures, stale-epoch, shed telemetry, attached-engine down, disk-pressure prompt)                             | Full v0.1 feature parity → cut v0.1.0               |

## First engine profile

basalt (jesdga95/basalt — NVIDIA Blackwell inference engine, OpenAI + Anthropic APIs). M2 ships this profile. The remaining six v0.1 engines (locked decision #3) follow the same contract, each an acceptance-checklist pass against the per-engine inventory on `research/engine-control-telemetry-apis`; their order within v0.1 is unsequenced.

## Tag scheme

- Single tag: **v0.1.0** at M14 (full v0.1 feature parity). No alpha tags.
- v0.1.1+ are fix releases as needed.
- Default `v*` tag namespace — the old `daemon-v*` / `v*` split predates the role-based single-binary decision (ADR 0001); one workspace version, one release per tag.

## Pipeline staging

- **Day one (M1):** ci.yml — actionlint/zizmor, `cargo fmt`, clippy, nextest; headless-isolation check (aankhd + aankh-core never take GUI dependencies, ADR 0001); desktop/wasm checks join once those crates have content.
- **M1:** `dist init` for the workspace (installers: shell, homebrew, npm; targets: Linux x64/arm64 + macOS arm/intel) — the release workflow sits idle until the first tag.
- **M11 (cockpit crate lands):** tauri-action workflow (macOS arm + Intel, ubuntu x64 + arm) → `.dmg` / `.app.tar.gz` / `.deb` / `.rpm` / `.AppImage`.
- **Just before v0.1.0 — one-time setup:** homebrew-tap repo + `HOMEBREW_TAP_TOKEN` PAT; npm org + `NPM_TOKEN` (scoped packages publish public); crates.io account + `CARGO_REGISTRY_TOKEN` (custom publish job — not a dist feature — order: aankh-protocol then aankhd); GHCR multi-arch image + one-time visibility flip to public.

## Channels at v0.1.0

GitHub Release + shell/PowerShell installers (aankhd) · Homebrew formula (aankhd) · npm fetch package (aankhd) · crates.io (aankh-protocol, aankhd) · GHCR multi-arch image · Tauri desktop bundles.

Deferred to v0.2 (future-works.md): AUR, Homebrew cask, all Windows channels.

macOS signing: ad-hoc (`signingIdentity: "-"`) for v0.1, with the Gatekeeper whitelist step documented in the release notes. An Apple Developer account ($99/yr) is bought only if aankh gets distributed beyond the operator; Developer ID + notarization (6 CI secrets) then replaces ad-hoc signing.

## Standing notes for implementers

- Introduction is CLI/protocol-driven until M14 lands the cockpit UI (M3 note).
- Alert surfaces split by layer: node-side detection rides M3/M4 (stale-epoch rejection, attached-engine down, shed-telemetry gap); surfacing rides M13/M14 (join failures, disk-pressure prompt, HITL modal).
- Milestone gate: CI green + the milestone demo works.
- This plan is plan-only wayfinder output; scope questions go to the map, not here.
