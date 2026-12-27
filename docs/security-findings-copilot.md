# Security and reliability findings

## Scope and method

- Code: branch `main`, commit `08af3d8`.
- Sources, shown in the **By** fields:
  - **C**: Copilot review.
  - **M**: `docs/security-review.md` on `securtiy-review-mac`.
  - **O**: `docs/audit-2026-12-26.md` on `security-review-omen`.
- M and O reviewed commit `4228973`. The only code difference from `08af3d8` is a removed test docstring.
- Every finding was confirmed by reading the source. Items marked **reproduced** were also run. Behavior marked **[inference]** depends on a runtime or third party and was not tested.
- No exploit was run.
- Claims that depend on the `docs` branch are not included.

## Summary

Any admitted node can make itself operator, and nobody verifies the identity of the hub or storage. Do not expose the system on a network that is not fully trusted until C1 and C2 are fixed.

No XSS was found, and no path from LLM output to a shell or file path. Workflow steps are only HTTP chat calls; there is no coding-agent executor. C1 and C2 must be fixed before one is added, or they become remote code execution.

Separately, several defects stop core functions from working: completions over 2 seconds fail (R1), the cockpit receives no events (R2), telemetry is dropped after a restart (R3) and publishing fails (R4).

## Listeners

| Listener | Address | Authentication | Encryption |
| --- | --- | --- | --- |
| Hub wire | `[hub].bind`, example `0.0.0.0:8420` | Ed25519 challenge against the roster, client to server only; role is self-declared | None (`ws://`) |
| Storage wire | `[storage].bind`, example `0.0.0.0:8421` | Ed25519 challenge with any self-generated key, then per-message roster checks | None (`ws://`) |
| Adapter data plane | `127.0.0.1`, ephemeral port | 256-bit bearer token on every route | None (loopback HTTP) |
| Spawned engines | Ephemeral port; bind address is set only for some engines | Only if `AANKH_ENGINE_API_KEY_*` is set; Ollama has none | None |

No TLS feature is enabled for `tokio-tungstenite` or `reqwest` (`Cargo.toml:37`, `:44`), so `wss://` and `https://` are unavailable.

## Security: Critical

### C1. Any admitted node can become operator

- **By:** C, M, O.
- **Location:** `crates/aankh-core/src/wire/hub.rs:353`, gates at `:464-645`, `:1026-1046`.
- **Attack:** a compromised node sends a correctly signed `Hello` with `viewer: true`.
- **Effect:** admit attacker keys, revoke every other node, resolve or rewrite human approvals, submit workflows, rewrite model mappings and registry URLs.
- **Cause:** every operator arm is `if admin || viewer`, and `viewer` is whatever the client declares.
- **Fix:** store a role on the roster entry, set only at admission. Ignore `hello.viewer` for permissions.

### C2. Hub and storage are never authenticated; traffic is plaintext

- **By:** C. O found parts (fake hub, epoch).
- **Location:** `crates/aankh-core/src/wire/node.rs:98-108`, `:328-368`, `crates/aankh-core/src/wire/admin.rs:31-58`, `crates/aankh-core/src/wire/storage.rs:961-1001`, `crates/aankh-core/src/promotion.rs:105-113`, `:177-185`, `crates/cockpit/src/wire.rs:131-160`.
- **Cause:** clients sign whatever nonce they receive and accept any `Welcome`. No pinned server key, TLS or per-frame authentication.
- **Attacks:**
  - A machine-in-the-middle relays the cockpit's login and holds an operator session.
  - Injected frames add `Admit` or `HitlResolve` to a cockpit session, or `StepDispatch` to a node session.
  - A rogue hub runs prompts on node engines, drives weight fetches to any URL and shows made-up runs.
  - A rogue hub sends `Ack` with `up_to = i64::MAX`, and the node deletes its queued telemetry and step results (`wire/node.rs:387-393`).
  - Promotion from a rogue source admits every key in its snapshot.
  - An epoch of `u64::MAX` makes a node reject the real hub and is persisted as the last epoch. A node with no known epoch has no stale check at all.
  - A storage-supplied address replaces even a configured hub (`wire/node.rs:269-272`).
  - A `0.0.0.0` bind is published as `ws://127.0.0.1`, so remote nodes dial their own loopback, where any local user can pose as the hub.
  - The cockpit resets its known epoch on reconnect.
  - `HubDiscover` returns the hub address and epoch to any self-generated key (`wire/storage.rs:761-764`).
- **Fix:** Noise, or mutual TLS with pinned node keys. A signed challenge alone does not stop frame injection. Publish a routable address and bound epoch jumps.

## Security: High

### H1. Any LAN host can claim an empty storage node

- **By:** C, M (rated Low), O.
- **Location:** `crates/aankh-core/src/wire/storage.rs:910-916`.
- **Attack:** while the storage roster is empty, a fresh key sends `HubReplicate` with a snapshot listing itself, or `HubRecordCas`.
- **Effect:** the attacker becomes the recorded hub and a storage member; nodes follow it and the real hub is refused as stale. An existing test pins the empty-roster pass as intended.
- **Fix:** provision the hub public key in storage config and fail closed.

### H2. Storage treats every member as the hub

- **By:** C. M found the parse order and epoch items.
- **Location:** `crates/aankh-core/src/wire/storage.rs:216-224`, `:771-917`.
- **Attack:** one compromised node sends replication, record, weight or run messages.
- **Effect:**
  - Redirect the cluster and replace the roster.
  - Read all hub state.
  - Overwrite cached models and unpin other nodes' models.
  - Forge any run's provenance, transcripts and artifacts.
  - Set the record to epoch `u64::MAX`; `saturating_add(1)` then never advances, so promotion stops working.
  - Destroy the backup with junk JSON: `ingest_snapshot` saves before it parses, and writes snapshot and roster separately.
- **Fix:** restrict replication, record swap and state reads to pinned hub-eligible keys; authorize run writes by assignment; parse first and write in one transaction; reject implausible epochs.

### H3. Any node can download all hub state

- **By:** C.
- **Location:** `crates/aankh-core/src/wire/hub.rs:730-752`.
- **Effect:** `HubHandoffRequest` returns the registry, step outputs, decisions, exchanges, lab mappings and workflows. There is no role check.
- **Fix:** allow only an operator or a key selected for promotion.

### H4. Step results are not tied to the assigned node

- **By:** C, M, O.
- **Location:** `crates/aankh-core/src/wire/hub.rs:709-722`, `crates/aankh-core/src/run.rs:808-830`, `:1060`.
- **Effect:** any connection, including a viewer, can complete another node's in-flight step. Forged output steers branches and approval prompts, and the real result is discarded. `attempts` resets to 0 on requeue, so a redelivered old result can also match a new dispatch.
- **Fix:** require the authenticated node ID to equal the assigned node, reject viewers and use a dispatch ID that never repeats.

### H5. Revocation can be outrun by a delayed handshake

- **By:** C.
- **Location:** `crates/aankh-core/src/wire/hub.rs:309-362`.
- **Attack:** send `Hello`, wait until revoked, then send `Auth`.
- **Effect:** the roster was read before the challenge and the one-time shutdown was already sent, so the session stays connected.
- **Fix:** recheck the roster atomically after `Auth` and per frame; time out the handshake.

### H6. vLLM is spawned without `--host`

- **By:** C, O.
- **Location:** `crates/adapter/src/profiles/vllm.rs:22-33`.
- **Effect:** vLLM then listens on all interfaces **[inference]** ([reference](https://safercomputing.com/reference/vllm-port-8000-api-key-and-host-binding.html)), bypassing the adapter token.
- **Fix:** pass `--host 127.0.0.1`, and set the host explicitly for every engine.

## Security: Medium

### M1. Unbounded connections and pre-authentication input

- **By:** C, M, O.
- **Location:** `crates/aankh-core/src/wire/hub.rs:218-240`, `:295-330`, `crates/aankh-core/src/wire/storage.rs:652-750`.
- **Effect:** no connection cap or handshake timeout. The hub accepts 64 MiB messages and 16 MiB frames before authentication (library defaults). Telemetry batch size is unbounded.
- **Fix:** timeouts, a connection cap, a small pre-authentication limit, bounded per-connection queues and accept backoff.

### M2. Unbounded memory, disk and work

- **By:** C, M, O.
- **Location:** `crates/aankh-core/src/weights.rs:96-103`, `:214-222`, `crates/aankh-core/src/wire/storage.rs:296-360`, `:869-897`, `:1063`, `crates/aankh-core/src/wire/node.rs:145-163`, `crates/adapter/src/server.rs:341`, `:374-384`, `crates/adapter/src/shared.rs:440-453`, `:786`.
- **Effect:**
  - Weight downloads are buffered whole, with no size cap or timeout.
  - A cache hit reads the whole weight file into memory to log its length.
  - `WeightPut` checks the size only after the last chunk; run writes have no quota.
  - Nodes spawn one task per dispatch with no limit.
  - Engine response bodies, SSE lines and log lines have no size limit.
  - A non-UTF-8 byte in engine output ends log draining.
- **Fix:** stream to disk, enforce sizes per chunk, use metadata on cache hits, bound dispatch concurrency and read logs as bytes.

### M3. Weights have no integrity check; registry URLs allow SSRF

- **By:** C, M.
- **Location:** `crates/aankh-core/src/weights.rs:86-88`, `:214-259`.
- **Effect:** no digest on download, upload or serve. The cache is keyed by model name, so two sources with the same name share one file. A hub- or operator-supplied URL can target internal services, and redirects are followed. No code was found that loads the cached file into an engine.
- **Fix:** carry an expected SHA-256, verify on put and get, include the source in the cache key and allow-list registry hosts.

### M4. Concurrent weight fetches share one staging file

- **By:** C, O.
- **Location:** `crates/aankh-core/src/weights.rs:90-95`, `crates/aankh-core/src/run.rs:1357-1397`.
- **Effect:** a prefetch and a dispatch for the same model can publish a partial file.
- **Fix:** one fetch per model and a unique `create_new` temp file.

### M5. Promotion can bring revoked keys back

- **By:** C.
- **Location:** `crates/aankh-core/src/promotion.rs:177-185`.
- **Effect:** the snapshot roster is only added to the local one, so a key revoked since this machine last served authenticates again.
- **Fix:** replace the roster in one transaction.

### M6. A local user can impersonate a spawned engine

- **By:** C.
- **Location:** `crates/adapter/src/shared.rs:296`, `:558`, `:668-673`, `crates/adapter/src/server.rs:300-316`.
- **Effect:** the port is picked, released, bound later and reused on every respawn. An impostor receives the engine API key and prompts and controls replies. Passthrough does not check readiness.
- **Fix:** a Unix socket in a private directory, or verify the listener owner, choose a new port per respawn and refuse when not ready.

### M7. Large step output can lock out the cockpit

- **By:** C. M found the frame-size mismatch.
- **Location:** `crates/aankh-core/src/wire/hub.rs:819-880`, `crates/cockpit/src/wire.rs:131`.
- **Effect:** every output of the last 50 runs goes in one message; the cockpit accepts frames up to 16 MiB. Past that it reconnects and fails again, so approvals cannot be loaded.
- **Fix:** truncate outputs on the hub and set matching limits on both sides.

### M8. Release pipeline is weakly protected

- **By:** C.
- **Location:** `.github/workflows/release.yml`, `publish-crates.yml`, `release-ghcr.yml`, `release-desktop.yml`.
- **Effect:** `release.yml` grants `contents: write` to the whole workflow and uses tag-only action references; `release-desktop.yml` uses `upload-artifact@v4` by tag; installers are piped from `curl` to a shell; the Homebrew token persists in the checkout; tags publish without tests; no `cargo audit` runs in CI.
- **Fix:** pin by commit SHA, scope permissions per job, verify installers, gate publishing on CI and use trusted publishing.

### M9. Spawned engines inherit the adapter token

- **By:** M.
- **Location:** `crates/adapter/src/shared.rs:675-679`, `crates/aankh-core/src/supervisor.rs:82-90`.
- **Effect:** the adapter receives `AANKH_ADAPTER_TOKEN` in its environment and does not remove it from engine processes. A compromised engine or plugin can call the adapter's authenticated routes.
- **Fix:** `env_remove` the token in `engine_command`.

### M10. Routing trusts node-reported telemetry

- **By:** M.
- **Location:** `crates/aankh-core/src/routing.rs:208-265`.
- **Effect:** a node that claims the model loaded, maximum free memory and an empty queue wins unpinned dispatches. It receives their prompts and writes their outputs.
- **Fix:** clamp reported values and let the operator restrict which nodes serve a role.

### M11. `purge --run ..` deletes the data directory

- **By:** C (rated Low), M.
- **Location:** `crates/aankh-core/src/weights.rs:31-47`, `crates/aankh-core/src/wire/storage.rs:569-577`.
- **Effect:** `safe_key` passes `.` and `..`. `storage purge --run ..` removes the database, weights, runs and node key. `""` and `.` remove all run history. A network `run_id` of `..` also writes one level above `runs/`.
- **Fix:** reject empty, `.` and `..`.

## Security: Low

| ID | Finding | Location | Fix | By |
| --- | --- | --- | --- | --- |
| L1 | Node key is created with umask permissions, then restricted; custom data directories keep default permissions | `aankh-core/src/identity.rs:54-70`, `cockpit/src/key.rs:17-24` | Create with 0600 and 0700 | C |
| L2 | Engine API keys are visible in process arguments | `adapter/src/profiles/{vllm,llama_cpp,sglang,basalt}.rs` | Environment or 0600 file | C, M |
| L3 | Predictable Basalt config path in the temp directory, opened following symlinks | `adapter/src/profiles/basalt.rs:46-64` | Private directory, `create_new` | C, O |
| L4 | Engine HTTP client follows redirects | `adapter/src/shared.rs:227` | Disable redirects | C |
| L5 | Root installer `chown` follows symlinks in the service directory | `aankhd/src/install.rs:165-170`, `:227-236` | `lchown` | C |
| L6 | macOS account password appears in process arguments and errors | `aankhd/src/install.rs:121-138`, `:239-243` | Do not pass or log it | C, O |
| L7 | An old gate approval can cover regenerated content after a loopback | `aankh-core/src/run.rs:1053-1123` | Reset downstream gates | C |
| L8 | Approval cards re-render, so a click can land on a different decision | `cockpit/frontend/runs.js:50-60`, `:335-348` | Update cards in place | C |
| L9 | Container runs as root; base images not digest-pinned; build omits `--locked` | `Dockerfile` | Non-root user, pin, `--locked` | C, M |
| L10 | The hub never checks the epoch of inbound frames, so a demoted hub keeps acting | `aankh-core/src/wire/hub.rs` | Reject mismatched epochs | M |
| L11 | If storage is unreachable, promotion proceeds, and two hubs can serve until it returns **[inference]**; the last-resort epoch comes from local state and can be lower than the cluster's | `aankh-core/src/promotion.rs:146-160`, `:188-211` | Require storage or an explicit override | M |
| L12 | Reinstall with a different `--import-key` silently keeps the old key | `aankhd/src/install.rs:182-188` | Compare and fail | M |
| L13 | Node applies `RosterUpdate` entries without re-deriving the node ID | `aankh-core/src/wire/node.rs:531-542` | Verify ID against key | M |

## Reliability and correctness

### High

| ID | Finding | Location | Fix | By |
| --- | --- | --- | --- | --- |
| R1 | The 2 s engine timeout covers the whole response: longer completions fail and streams truncate | `adapter/src/shared.rs:49`, `:265` | Connect and read timeouts | C, M, O |
| R2 | Cockpit is inert: generated capabilities are `{}`, so event listening is denied **[inference]**, and `lab.js` redeclares `esc` (**reproduced**) | `cockpit/tauri.conf.json`, `cockpit/frontend/lab.js:3` | Add a capability file; rename the helper | C, O |
| R3 | After a restart with an empty outbox, sequence numbers restart at 1; the hub skips and acknowledges them, so telemetry is deleted | `aankh-core/src/outbox.rs:86`, `telemetry.rs:191-224` | Persist a monotonic counter | O |
| R4 | Publishing fails: internal dependencies have no version (**reproduced** with `cargo publish --dry-run -p aankh-core`), and `aankh-core` and `aankh-adapter` depend on each other, one as a dev-dependency | `Cargo.toml`, `adapter/Cargo.toml` | Add versions; break the cycle | O |
| R5 | A loopback over 3 or more steps re-runs only its target and stalls; pending re-runs are lost on hub restart | `aankh-core/src/run.rs:493-507`, `:1053-1093` | Requeue the whole path; persist the flag | O |
| R6 | An engine marked permanently down, or out of restart credit, is respawned every tick | `aankh-core/src/supervisor.rs:251-330` | Persist a down flag | O |
| R7 | Promotion publishes the hub record before restoring state; a failed restore leaves a hub serving stale state | `aankh-core/src/promotion.rs:146-168` | Restore, then swap | M, O |

### Medium

| ID | Finding | Location | Fix | By |
| --- | --- | --- | --- | --- |
| R8 | A crash between resolving and applying a decision strands the run | `aankh-core/src/hub_state.rs:692-740` | Reload resolved, unapplied decisions | O |
| R9 | A decision resolved in the same tick as a cancel can still change the cancelled run | `aankh-core/src/run.rs:1678-1725`, `:2021` | Recheck run state on apply | O |
| R10 | Hard dependency minimums are skipped on rerun, and for a dependent already in flight | `aankh-core/src/run.rs:1141`, `:1221` | Check minimums before every dispatch | M, O |
| R11 | Weight pins leak on each hub restart, which blocks storage eviction | `aankh-core/src/run.rs:529`, `wire/storage.rs:440` | Persist or reconcile pins | O |
| R12 | A SQL error during outbox commit loses the staged rows | `aankh-core/src/outbox.rs:131` | Take rows only after commit | O |
| R13 | An all-unparseable telemetry batch is resent forever; one corrupt row stops rollups; rollup folding is not transactional | `aankh-core/src/wire/hub.rs:662-672`, `telemetry.rs:228-270` | Skip and record bad rows; use a transaction | M, O |
| R14 | The node weight cache never evicts by default, evicts only after a successful write, and fails a step if the upload cannot be queued; `disk_bytes = 0` is accepted | `aankh-core/src/config.rs:163`, `:213`, `weights.rs:222-259` | Sane floor, evict on failure, reject 0 | O |
| R15 | Run history is never pruned and the full state is re-serialized every second | `aankh-core/src/promotion.rs:42`, `:291-340` | Retention and incremental replication | M |
| R16 | One undeliverable row blocks all later storage uploads; a hex-encoded artifact over about 16 MiB exceeds the 32 MiB frame cap | `aankh-core/src/wire/storage.rs:1133-1196`, `run.rs:2140-2151` | Chunk artifacts; quarantine bad rows | M |
| R17 | Engines can outlive a crashed adapter | `aankh-core/src/supervisor.rs:251-270`, `:355` | Kill the process group | C, O |
| R18 | Adapter rejects bodies over 2 MiB, and hangs waiting for a signal after a server error | `adapter/src/server.rs:300`, `shared.rs:363-373` | Raise the limit; fail fast | O |

### Low

| ID | Finding | Location | By |
| --- | --- | --- | --- |
| R19 | Every reconnect resets the orphan deadline, so a flapping node holds work indefinitely | `aankh-core/src/run.rs:753-771` | M |
| R20 | Nodes reporting less often than every 60 s drop out of routing | `aankh-core/src/telemetry.rs:228-270`, `:370` | M |
| R21 | No ceiling on workflow steps or `max_attempts`; fixed retry delay; linear step lookup | `aankh-core/src/workflow.rs:93`, `:103`, `:238` | M |
| R22 | Approvals never expire or escalate | `aankh-core/src/run.rs` | M |
| R23 | Routing is blind after promotion until nodes report again; missing values compare as equal | `aankh-core/src/hub_state.rs:859`, `routing.rs:251-264` | M |
| R24 | The prefetch set is never cleared after eviction | `aankh-core/src/run.rs:536`, `:2218` | M |
| R25 | Daemon exits with code 0 if signal registration fails | `aankhd/src/run.rs:232-238` | O |
| R26 | Frontend: no `pointercancel` cleanup, selected step carries across runs, unescaped selectors; cockpit mixes two epoch variables | `cockpit/frontend/{editor,runs,app}.js`, `cockpit/src/wire.rs` | O |
| R27 | Config validation checks only engines; the env parser trims secret values | `aankh-core/src/config.rs:213`, `secrets.rs:29-44` | M |
| R28 | `Envelope.ack` is never read; the outbox shed message says telemetry for any row kind | `aankh-protocol/src/lib.rs:62`, `aankh-core/src/outbox.rs:221` | O |

## Dependencies and secrets

- `cargo audit` reports RUSTSEC-2026-0620 in `curve25519-dalek` 4.1.3 (C, M). It needs a nightly build on an AVX-512 CPU; CI and the Dockerfile use stable.
- A pattern scan for common key and token formats over the 33 commits on `main` matched only test tokens. The scan was not exhaustive.

## Controls that held up

- Signatures use `verify_strict`, separate length-prefixed domains and 32-byte random nonces.
- `node_id` is derived from the public key and must match the roster key.
- Telemetry is attributed to the session's node ID.
- SQL values are parameterized.
- Artifact path segments are checked.
- The adapter listens on loopback only and requires a random 256-bit token (but see M9).
- No shell is used to spawn engines or probes.
- HITL resolution is atomic and edited definitions are re-validated.
- The cockpit escapes untrusted strings, sets a `default-src 'self'` policy and never sends the private key to the frontend.
- The systemd service runs as an unprivileged user with `NoNewPrivileges`.

## Rejected claims

| Claim | Source | Why |
| --- | --- | --- |
| CI is SHA-pinned with minimal permissions | M | `release.yml` uses tags and `contents: write` |
| Adapter token is ChaCha20Poly1305 | M | 32 random bytes, hex-encoded |
| Cockpit has no CSP | M | `tauri.conf.json` sets one |
| Model output can create a `LabUpdate` | M | The cited lines handle weight messages; only the cockpit creates lab updates |
| `purge --run ""` or `.` wipes the data directory | M | They remove only `runs/` |
| Some databases have no busy timeout | M | `rusqlite` sets 5000 ms on open |
| `release-desktop.yml` has no `concurrency` group | M | It has one |
| Uncommitted `crates/*/Cargo.lock` files | M | The workspace uses one lock file |
| SGLang binds `0.0.0.0` by default | O | Default is `127.0.0.1` ([documentation](https://docs.sglang.io/docs/advanced_features/server_arguments)) |
| An epoch-0 hub disables the stale check | O | Only on a node with no known epoch; a known epoch is never lowered |
| `Ack` with `u64::MAX` wipes the outbox | O | That value fails integer conversion; `i64::MAX` does wipe it (see C2) |

## Not included

- Documentation drift and design-record conflicts (O): they depend on the `docs` branch.
- Dropped pending re-run and double-counted self-loop iteration (O): not verified.
- Missing `SECURITY.md` (M): project convention bans extra documentation.
- Lazy role-to-tier validation (M): a queued reason is recorded, so it was not treated as a defect.

## Fix order

1. C1: roles on the roster.
2. C2: authenticated, encrypted transport with pinned keys.
3. H1 and H2: pinned hub-eligible keys and fail-closed storage.
4. H3 to H6, M9 and M11.
5. R1 to R7.
6. Remaining Medium, then Low.
