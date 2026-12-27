# Sidecar adapter precedents for engine plugins

Research for aankh ticket #2 ("Research: sidecar adapter precedents for engine plugins"), feeding the
decision "Decide: engine adapter contract and v0.1 adapter set". Question: how do existing tools plug
inference engines / model runtimes into a control plane as separate pluggable processes, and what does
a stable adapter contract need?

All claims cite primary sources (official docs, source code, first-party APIs) at the time of writing.

## 1. Ollama: bundled engine binary, one child process per loaded model

Ollama's control plane (the `ollama` server, `server/sched.go`) does not embed an engine. It spawns a
bundled `llama-server` binary as a child process per loaded model and talks to it over loopback HTTP:

- **Discovery**: `FindLlamaServer()` locates the `llama-server` binary in the app's `lib/ollama/`
  directory, with a candidate search covering packaged layouts next to the executable and working
  directory (`llm/llama_binary.go`, `llm/llama_server.go`). There is a single binary that dynamically
  loads GPU backend libraries at runtime rather than one binary per GPU vendor.
- **Spawn**: `startLlamaServer()` allocates a port by binding `localhost:0` and closing the listener
  (falling back to a random port in 49152–65534), then launches the binary with a minimal CLI flag
  set (`--model`, `--port`, `--host 127.0.0.1`, `--no-webui`, `--offline`, context/parallelism, GPU
  offload, KV cache types) letting the engine auto-detect the rest. The child is registered with a
  "runner job" so it can be reaped.
  (https://github.com/ollama/ollama/blob/main/llm/llama_server.go)
- **Handshake / readiness**: no structured handshake. The scheduler polls `GET http://127.0.0.1:<port>/health`
  until it reports a status; the response body is a JSON status enum: `ok` (ready), `loading model`,
  `no slot available`, or `error` with a message. Load waiting is a stall-timeout loop keyed on log
  activity (`WaitUntilRunning`), so a slow but progressing load is not killed, and a dead child is
  reported with its exit status and last error message.
  (https://github.com/ollama/ollama/blob/main/llm/llama_server.go)
- **Data plane**: all inference is HTTP against the child — `/completion`, `/v1/chat/completions`,
  `/v1/embeddings`, `/tokenize`, `/detokenize`, `/apply-template`, all on `127.0.0.1:<port>`.
- **Telemetry / diagnosis**: Ollama scrapes the child's stdout/stderr for VRAM buffer sizes (warns
  when parsing fails, e.g. log format drift), OOM messages, and per-device free VRAM at load time.
  Failures surface the child's last error lines to the user.
- **Lifecycle policy**: models stay loaded for a keep-alive duration (default 5 minutes,
  `OLLAMA_KEEP_ALIVE`; per-request `keep_alive` override, `0` means unload immediately —
  `server/routes.go` handles `keep_alive: 0` explicitly). The scheduler caps concurrent loaded models
  (`OLLAMA_MAX_LOADED_MODELS`, defaulting to a per-GPU heuristic) and evicts LRU runners to make room;
  on load failure it may evict _all_ models once and retry, explicitly to prevent infinite retry
  loops. Manifests can declare preferred engine "runners" (variants), and the scheduler selects among
  them per model.
  (https://github.com/ollama/ollama/blob/main/server/sched.go,
  https://github.com/ollama/ollama/blob/main/envconfig/config.go)
- **Cancellation**: inference requests are bound to the HTTP request context; client disconnect
  cancels generation and is mapped to HTTP 499 "request canceled".
  (https://github.com/ollama/ollama/blob/main/server/routes.go)

## 2. jan.ai: extension host + supervised worker sidecar with a stdout handshake

Jan (Tauri desktop app) is the closest precedent to aankh's shape. Two layers:

**Extension model (plugin surface).** Extensions are declared in a `package.json` `jan` manifest and
run in sandboxed Web Workers. The manifest carries an `apiVersion` as a caret range (`^1.0.0`): an
extension whose range the host does not satisfy fails to install or start with an explicit message
("needs extension API …, host provides …"); additions ship in minor versions, deprecations last at
least one minor release and 90 days, removal only in a major. Extensions can contribute "model
providers" that speak the OpenAI API.
(https://github.com/janhq/jan/blob/main/docs/src/pages/docs/desktop/extensions/manifest.mdx,
https://github.com/janhq/jan/blob/main/docs/src/pages/docs/desktop/extensions/api.mdx,
https://docs.jan.ai/desktop/extensions)

**Engine abstraction.** Locally registered engines implement an abstract `AIEngine` class registered
with an `EngineManager` keyed by provider string: `getSettings/updateSettings`, `get/list` (model
info), `load(modelId, settings) -> SessionInfo`, `unload(sessionId)`, `chat(...)`, `getLoadedModels()`,
`isToolSupported(modelId)`, plus import/delete/update for the model catalog.
(https://github.com/janhq/jan/blob/main/core/src/browser/extensions/engines/AIEngine.ts,
https://github.com/janhq/jan/blob/main/core/src/browser/extensions/engines/EngineManager.ts)

**Worker sidecar (the crash boundary).** Since Jan v0.8.5 the llama.cpp engine ships with the app and
runs as a separate `jan-llama-worker` process, supervised by a Tauri plugin. The source comment states
the rationale outright: `GGML_ASSERT` calls `abort()` unconditionally and no `catch_unwind` contains
it, so "a VRAM OOM or a Vulkan device loss must cost the model, not the app".
(https://github.com/janhq/jan/blob/main/src-tauri/plugins/tauri-plugin-llamacpp/src/engine/worker.rs)

Key contract details visible in that supervisor:

- **Handshake**: the worker prints exactly one JSON line on stdout and nothing else, then serves. It
  carries `port`, `pid`, `models` (list), `cuda_toolkit` (build info that decides driver requirements),
  and `devices` (GPU identity list; `null`/"not reported" is deliberately distinct from an empty list,
  "this machine has no GPU"). A structured stdout line beats stderr scraping: no version-dependent log
  phrasing to match, no race against a log file.
- **Port allocation**: the supervisor passes port `0` and the OS chooses; the handshake reports it
  back, which cannot collide (explicitly contrasted with the router path's `49152 + random` guess).
- **Timeouts**: 30 s handshake timeout (worker answers before loading anything); 15 s graceful
  shutdown timeout after it accepts `/shutdown`.
- **Auth**: a bearer token is passed via the environment variable `JAN_LLAMA_API_KEY`, never an argv
  flag, because argv is world-readable via `ps` / `/proc/<pid>/cmdline`.
- **Loopback discipline**: the HTTP client for the worker disables proxies (`no_proxy`) because VPN /
  corporate PAC setups otherwise capture `127.0.0.1` requests and every model load fails with a bare
  connection error even though the worker is up.
- **Error classification**: `WorkerError` distinguishes spawn failure, wrong architecture (macOS
  `EBADARCH` — not transient, callers must not retry), handshake failure, and timeout. Runtime faults
  (OOM vs backend crash) are classified from stderr lines with debouncing (3 s) and a kept stderr tail
  (4 lines) so the user sees a cause, not "connection refused". Exit status is rendered per-platform
  (NTSTATUS hex on Windows, signal name on Unix).
- **Load/unload lifecycle**: load is polled to completion; `/models/unload` returns once shutdown is
  _initiated_, so the supervisor polls until actually unloaded (bounded wait). Load progress is
  consumed from an SSE stream (`/models/sse`): ordered `status_change` events (`loading`, `loaded`,
  `unloaded` with exit code) plus a `progress` payload with `current` stage, `stages` list, and
  `value` fraction. SSE ordering makes a post-`loading` `unloaded` transition definitively this
  attempt's outcome, unlike a `/models` snapshot which can carry stale failures.
  (https://github.com/janhq/jan/blob/main/src-tauri/plugins/tauri-plugin-llamacpp/src/commands.rs)
- **Versioning**: the engine version is bundled with the app and updates with it; there is no
  separate engine version to pick, and the settings page shows version/build/commit for bug reports.
  Running a different engine version means running your own `llama-server` as a custom endpoint.
  (https://docs.jan.ai/desktop/local-engine/llama-cpp)

## 3. LocalAI: backend processes with a gRPC contract and lifecycle watchdogs

LocalAI is a Go server whose models each run in a "backend" — a separate process, distributed as an
OCI image with `run.sh` as entrypoint. The control plane dials each backend over gRPC (localhost, or
to a worker node's backend in distributed mode).

- **Contract**: the `Backend` interface (pkg/grpc/backend.go) is deliberately split into
  `InferenceBackend` (one discrete call each: `Predict`, `PredictStream`, `Embeddings`, …) and
  `ControlBackend` (lifecycle/control-plane: `IsBusy`, `HealthCheck`, `LoadModel`, `Status`,
  `TokenizeString/Detokenize`, `GetTokenMetrics`, slot cache, streaming constructors). The split
  exists so wrappers get a compile-time guarantee about which methods need per-call accounting —
  "inference can't be added without an accounting decision".
  (https://github.com/mudler/LocalAI/blob/master/pkg/grpc/backend.go)
- **Backend requirements doc**: implement the backend interface (gRPC or HTTP), handle model loading
  and inference, provide top-level `run.sh`, publish to a registry/gallery. Templates exist for
  Python, Go, C++. (https://localai.io/docs/models/backends)
- **Crash isolation**: backends are separate processes by construction; a hung or stuck backend is
  detected by a _busy watchdog_ (terminate models processing too long) and an _idle watchdog_
  (unload models unused for a TTL). Graceful shutdown waits up to 30 s for in-flight requests and
  returns a "model is still busy" error; `LOCALAI_FORCE_BACKEND_SHUTDOWN` escalates to process
  termination, skipping the backend `Free()` RPC.
  (https://localai.io/docs/models/vram-management, https://localai.io/docs/models/backends)
- **Admission control**: `LOCALAI_MAX_ACTIVE_BACKENDS` caps loaded models with LRU eviction that
  skips models with active API calls (configurable retry count/interval), plus per-model concurrency
  groups (anti-affinity).
- **Cancellation**: cooperative, checked between decoded results — a batch in flight may finish first.
  The llama.cpp backend also treats the first failed stream write to the client as final and returns,
  releasing the slot; the docs warn that without `max_tokens` an abandoned request can wedge a node
  for tens of minutes. (https://localai.io/docs/models/backends#llamacpp-request-cancellation)
- **Upgrade safety**: backend upgrades start the new build from its final path on a free port, wait
  up to 40 s for a health check, and only delete the old build after the new one answered once;
  failure restores the previous build with a structured `error_key` (`download`/`verify`/`swap`/
  `start`) and a tail of the new build's stderr (≤512 bytes) in the error text. The health check
  "proves that the build starts and listens. It loads no model."
  (https://localai.io/docs/models/backends)

## 4. LM Studio: the engine host _is_ the control plane's HTTP API

LM Studio inverts the relationship: the desktop app hosts engines internally and exposes a local
server (`lms server start`, or the headless `llmster` service on Linux) that external apps use.
Relevant contract surface:

- **Model listing with state**: `GET /api/v0/models` returns each model with `state` (`loaded` /
  `not-loaded`), type, arch, quantization, `max_context_length`. Responses carry `stats`
  (`tokens_per_second`, `time_to_first_token`, `generation_time`, `stop_reason`), `model_info`, and
  the `runtime` that served it (`name` like `llama.cpp-mac-arm64-apple-metal-advsimd`, `version`,
  `supported_formats`). (https://lmstudio.ai/docs/developer/rest/endpoints)
- **Explicit load/unload**: `POST /api/v1/models/load` takes model + load config (context_length,
  flash_attention, kv-cache offload, …) and returns `instance_id`, `load_time_seconds`, `status`,
  and optionally the final resolved `load_config` (`echo_load_config`). There are matching
  download/unload/download-status endpoints.
  (https://lmstudio.ai/docs/developer/rest/load)
- **JIT loading + TTL + auto-evict**: first request to a model JIT-loads it; a per-request `ttl`
  field (default 60 min app-wide) auto-unloads idle models; "auto-evict" keeps at most one JIT model
  loaded. This is memory policy expressed in the API, not just config.
  (https://lmstudio.ai/docs/developer/core/ttl-and-auto-evict)
- **Versioning**: the API is versioned (`/api/v0` vs `/api/v1`, plus an OpenAI-compat surface) with a
  published API changelog. (https://lmstudio.ai/docs/developer/rest/endpoints,
  https://lmstudio.ai/docs/developer/api-changelog)

## 5. vLLM / SGLang: standalone servers, orchestrator-facing health and abort semantics

vLLM and SGLang are not sidecar-managed by a desktop app; they are deployed as standalone
OpenAI-compatible servers (Docker/K8s/bare metal) that higher-level orchestrators treat as services.
Their contribution to the contract question is the _readiness and abort vocabulary_ an orchestrator
needs:

- **Two-tier health**: vLLM separates `/health` (liveness: API server + engine processes alive) from
  `/health_generate` (readiness: every engine rank can run the model _right now_; 503 with a JSON
  reason: `engine_dead`, `sleeping`, `probe_timeout`, `probe_failed`). The docs state the policy: use
  `/health_generate` for readiness and `/health` for liveness "so that a sleeping or temporarily slow
  server is taken out of rotation instead of restarted".
  (https://docs.vllm.ai/en/latest/serving/online_serving/openai_compatible_server)
- **Sleep/wake**: `/sleep`, `/wake_up`, `/is_sleeping` release GPU memory (weights offloaded to CPU,
  KV cache discarded; level 1 vs level 2 sleep) without stopping the server — a cheap "unload but
  keep the process" primitive. (https://docs.vllm.ai/en/latest/features/sleep_mode)
- **Request abort**: `/v1/responses/{response_id}/cancel` and `/abort_requests` (all in-flight, or
  given `request_ids`) abort without pausing the scheduler.
  (https://docs.vllm.ai/en/latest/serving/online_serving/openai_compatible_server)
- **SGLang** mirrors this: `/health`, `/health_generate`, `/ready` (200 when accepting requests; 503
  while starting/paused/unhealthy/shutting down), `/flush_cache`, and admin endpoints gated behind a
  separate admin API key. (https://github.com/sgl-project/sglang/blob/main/docs/docs/basic_usage/native_api.mdx)

## 6. What a stable adapter contract needs

Synthesizing the precedents, every system that spawns engines as processes converges on the same
contract elements:

1. **Spawn + handshake.** Spawn the engine as a child process with a config file / CLI args and a
   requested-or-zero port; require a single structured readiness line (jan's stdout JSON: port, pid,
   models, capabilities/devices) before any traffic. Ollama's lack of a handshake (poll `/health` and
   scrape logs) is the cautionary case: log scraping breaks on version drift, which Ollama itself
   warns about in-code. Port 0 + OS assignment avoids collisions (jan explicitly).
2. **Two-tier health.** Liveness (`/health`: process alive) must be distinct from readiness
   (`can serve generation now`, with a reason enum). vLLM/SGLang's reason codes (`engine_dead`,
   `sleeping`, `probe_timeout`) and Ollama's status enum (`ok` / `loading model` / `no slot available`
   / `error`) are both instances. Readiness failures must not trigger restarts of merely-slow
   engines.
3. **Model listing with state.** Listing must include per-model state (loaded / not-loaded /
   loading), capabilities (context length, quantization, modalities), and the runtime/version that
   would serve it (LM Studio, jan handshake `models`).
4. **Load/unload as explicit operations.** Load takes a config and returns an instance/session id
   plus resolved config (LM Studio `echo_load_config`); unload is asynchronous with a bounded wait
   (jan: `/models/unload` returns when shutdown is _initiated_, then poll; LocalAI: 30 s graceful
   window then "still busy" or force). Keep-alive/TTL/auto-evict policy belongs to the control plane
   or the adapter config, consistently expressed (Ollama `keep_alive`, LM Studio `ttl`).
5. **Streaming inference + progress events.** Token streaming (SSE or stream RPC) plus _load_
   progress as ordered events (jan's `/models/sse` `status_change` + `progress{current,stages,value}`)
   so a long model load is observable and its failure attributable to this attempt.
6. **Cancellation.** Per-request cancel by id (vLLM `/abort_requests`, `/cancel`), with documented
   cooperative semantics (LocalAI: checked between decoded results; in-flight batch may finish).
   Client disconnect must cancel generation (Ollama 499). Adapters without cancel let abandoned
   requests wedge the engine (LocalAI's docs warn of exactly this).
7. **Telemetry push.** Two channels in practice: (a) structured stats in responses — tokens/s, TTFT,
   generation time, stop reason (LM Studio), token metrics RPC (LocalAI `GetTokenMetrics`); (b)
   engine log/stderr capture with fault classification and debounce, plus a kept tail for error
   reports (jan, Ollama, LocalAI's upgrade stderr tail). aankh's Node telemetry maps to (a) as the
   contract and (b) as diagnosis.
8. **Crash isolation + restart policy.** Process boundary is non-negotiable when the engine can
   `abort()` (jan's stated rationale). The contract needs: fault classification (OOM vs backend vs
   wrong-arch), a no-retry class for permanent errors (jan `WrongArchitecture`), bounded one-shot
   retry strategies (Ollama evict-all-and-retry-once), busy/idle watchdogs for hung engines
   (LocalAI), and graceful-then-forced shutdown escalation.
9. **Protocol versioning.** Declare a contract version at handshake and refuse mismatched peers
   explicitly (jan: caret `apiVersion`, fail at install/start with a named message; LM Studio:
   versioned API paths + changelog). Optional capability fields should distinguish "not reported"
   from "empty" (jan's `devices` field) so older adapters keep working.
10. **Transport hygiene for loopback**: bearer token via environment (never argv — world-readable),
    proxy-immune loopback client (jan's `no_proxy` lesson), bind `127.0.0.1` only.

## 7. stdio-JSON vs local-HTTP as the adapter protocol

What the precedents actually chose:

| System                    | Spawn channel        | Data plane                                |
| ------------------------- | -------------------- | ----------------------------------------- |
| Ollama                    | argv + env           | loopback HTTP (`llama-server`)            |
| jan worker sidecar        | argv + env (token)   | stdout JSON handshake, then loopback HTTP |
| LocalAI backends          | OCI image + `run.sh` | gRPC over localhost                       |
| vLLM / SGLang / LM Studio | server process       | HTTP (OpenAI-compatible + native)         |

**No precedent uses pure stdio-JSON for the inference data plane.** stdio is used only for the
handshake/lifecycle signal (jan's single JSON line) and log capture. The reasons visible in the
sources:

- **Streaming and cancellation are native to HTTP**: SSE for token streams, request-id abort
  endpoints, disconnect-as-cancel. Over stdio you must reinvent framing, multiplexing (concurrent
  requests on one pipe), backpressure, and cancel messages — and a blocked write stalls the whole
  pipe (LocalAI's "first failed write is final" problem exists precisely because streams are
  fragile).
- **The ecosystem already speaks HTTP**: llama.cpp's `llama-server`, vLLM, SGLang, LM Studio, and
  Ollama's own API all expose OpenAI-compatible or near-compatible HTTP. An adapter that wraps an
  existing server gets model listing, chat/completions, embeddings, and streaming for free; jan
  supports "run your own llama-server and connect it as a custom endpoint" as the escape hatch.
- **Debuggability and ops**: `curl` against the adapter, per-process log viewers (LocalAI's backend
  logs page), health probes from load balancers, proxy/firewall tooling — all assume HTTP.
- **stdio's real advantages** are narrow: no port allocation, no auth surface, no proxy interception,
  no TOCTOU on the port. jan mitigates all four anyway (port 0, env token, no_proxy client), and
  those mitigations are ~20 lines, versus reinventing RPC over a pipe.
- **gRPC (LocalAI)** buys typed contracts and streaming but forces a codegen'd dependency on every
  adapter author and a heavier runtime; its value is the compile-time interface split, which a
  checked-in schema + conformance test can give HTTP too.

**Recommendation shape for aankh**: stdio (or a one-shot config/stdout line) for spawn handshake +
capability declaration, then loopback HTTP with a versioned JSON contract (SSE streaming, request-id
cancel, two-tier health) as the data plane — i.e. the jan pattern generalized, with the contract
versioned like jan's `apiVersion` and readiness/reason semantics like vLLM's. Adapters for engines
that already serve OpenAI-compatible HTTP (vLLM, SGLang, llama.cpp `llama-server`, Ollama) can be
thin: spawn-or-discover, port, health-poll, passthrough.

## Implications for aankh

Consumed by the decision ticket **"Decide: engine adapter contract and v0.1 adapter set"**:

- The adapter contract should be the 10-point list in §6, with handshake-on-stdio + loopback-HTTP
  data plane (§7). Protocol version declared at handshake; mismatch = refuse, jan-style.
- Health must be two-tier (liveness vs generation-ready with reason codes) or aankh's node registry
  will restart slow engines instead of routing around them (§6.2, vLLM precedent).
- Load/unload must be explicit, async-with-bounded-wait, and carry resolved config back (§6.4);
  keep-alive/TTL policy should live in the adapter config so Nodes reclaim VRAM without the Hub
  polling (§4 LM Studio).
- Cancellation by request id with documented cooperative semantics is mandatory, not optional
  (§6.6) — Run steps that abandon mid-generation must not wedge a Node's engine.
- Crash isolation is a process boundary per engine class that can `abort()` (§6.8, jan); the
  restart policy needs a permanent-failure class (wrong arch, missing GPU backend) that never
  retries, and watchdogs for hung engines.
- v0.1 adapter set is cheap if it follows §7: llama.cpp (`llama-server`), Ollama, and vLLM all
  already serve HTTP; the adapter work is spawn/discovery + handshake + health + passthrough, not
  a new inference protocol.
