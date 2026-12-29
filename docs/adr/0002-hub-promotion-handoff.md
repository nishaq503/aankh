# Hub promotion and zero-loss state handoff

The homelab runs exactly one **Hub** at a time, movable by human-initiated **Promotion**, and the owner demanded zero data loss anywhere in the cluster. Snapshot-on-demote backup leaves hub-born data (Run definitions, HITL resolutions, registry changes) exposed between snapshots, and Node-side buffers alone cannot cover data that never touches a Node. We decided: hub state is continuously replicated to the storage node; every Node keeps a bidirectional **Outbox** (wire data generated or received, held until the destination confirms durable persist, RAM hot tier with group-commit disk durability), and the Hub buffers pending hub→Node **StepDispatch** frames in replicated hub state instead of dropping them when the target Node is disconnected — dispatch-only scope: roster changes ride Welcome at re-registration and revocation kicks stay immediate — flushing them when the Node's session resumes, with the orphan-grace clock starting at delivery so buffered dispatches never age out; promotion runs acquire → swap → demote with direct handoff from the old Hub as the default and the storage snapshot plus replicated tail as fallback; the storage node arbitrates a current-Hub record (identity, address, epoch) swapped by compare-and-set, and any Hub that finds itself not-current demotes itself; Nodes re-register by querying that record (storage discovery), with manual `aankhd join` as the last resort; bootstrap is uniform promotion with no special path.

## Considered Options

- **Snapshot-only or periodic-only backup:** rejected — minutes-wide loss windows contradict the zero-loss commitment.
- **Storage node as continuous mirror of all Node data:** rejected — makes the storage node a central write target and drags the still-foggy storage protocol into this decision.
- **Self-demote-only split-brain guard:** rejected — a partitioned old Hub keeps serving and replicating as a phantom Hub.
- **Swap-then-acquire promotion ordering:** rejected — two machines are authoritatively Hub during the transfer, and a failed transfer leaves a promoted Hub with nothing to serve.
- **Spill-only RAM buffering (RAM until quota, then disk):** rejected — Node power loss destroys everything unspilled.
- **Redirect-on-demote re-registration:** rejected — storage discovery subsumes it, because the current-Hub record already exists for arbitration.

## Consequences

- The storage-node protocol gains a concrete surface: opaque blob ingest (snapshots, replicated tail, flushed outboxes), one structured current-Hub record, and Node flush endpoints — the registry and artifact-store layout graduates to its own ticket.
- The wire-protocol ticket owes epoch/record semantics, the hub→storage replication channel, Node→storage discovery/flush channels, the hub→hub handoff channel, and the UI channel (Tauri cockpit only — no web cockpit in v0.1).
- The Run-lifecycle ticket owes resume semantics: in-flight Runs re-drive from the snapshot plus Node-buffered deltas.
- Durability scope shipped as dispatch-only buffering: hub→Node **StepDispatch** frames for a disconnected Node live in hub state — replicated to storage, surviving hub restart — and flush when the session resumes; every other frame class stays immediate, recovered by re-registration (Welcome) or the orphan retry policy. Reconcile-on-restart remains the backstop for steps whose dispatch was delivered but never reported.
- The telemetry ticket must reconcile retention with outbox quotas; the service-packaging ticket owns quotas, the group-commit interval, storage-address config, the promotion command surface, and the replication mechanism (embedded vs sidecar).
- Compound failure (storage node and old Hub both unreachable at promotion) degrades to Node-buffer reconstruction — outside the zero-loss commitment, which covers any single machine's death.
- starting-thoughts/ carries no handoff or trust story; this ADR and ADR 0003 (wire transport and per-Node key identity) govern.
