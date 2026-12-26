# Role-based daemon, pure-client desktop

The v0.1 charting decisions — aankh-core as a service on every machine, exactly one promotable Hub, any machine with a screen runs the UI — broke the starting-thoughts split (aankh-core embedded in the Tauri desktop, thin `aankhd` on nodes). We decided on one role-based `aankhd` binary carrying aankh-core (a library crate) plus telemetry and execution on every machine, with **Hub** and **Storage** as capabilities a **Node** can hold, and the Tauri desktop as a pure UI client over the wire protocol. Promotion is a role flip in the running daemon; subsystems are capability-gated (always-on: telemetry collector, Engine sidecar supervision, work executor; hub: node registry, workflow scheduler, model router, HITL queue; storage: model registry, Run artifact store, hub-state backup target). The storage capability is declared in aankh.toml; the hub capability is granted only by promotion.

## Considered Options

- **Embedded hub (starting-thoughts):** core inside the Tauri process, thin aankhd on nodes. Rejected: promotion would swap which _process_ hosts the hub — two hosts for one control plane, GUI deps on the hub path, and state handoff between different process models.
- **Full subsystems everywhere:** every aankhd runs scheduler/router idle. Rejected: wasted resources and split-brain risk.
- **Merge aankh-core into the binary crate:** rejected: loses the library boundary the Slack fast-follow and integration tests need.

## Consequences

- starting-thoughts/ README, agents-template.md, and directory-structure.md are overridden: aankh-desktop depends on aankh-protocol only; aankhd depends on aankh-core.
- The wire-protocol decision must answer UI relay topology: a cockpit on a non-hub machine goes through its local aankhd, or connects directly to the hub.
- Service packaging covers a single binary on every machine, hub machines included.
- The tray-persistence rule shrinks: the daemon owns Runs; closing the desktop window is harmless.
- Headless isolation is enforced by crate boundaries plus CI: aankhd and aankh-core never take GUI dependencies.
- M11 amendment: the UI relay topology is resolved — the cockpit connects **directly** to the hub as an admitted viewer peer (its own identity, telemetry fanout only), not through a local aankhd; relaying cockpit traffic through the local daemon stays a later option if fanout outgrows the hub.
