# Control and telemetry APIs for the seven v0.1 engines

Research for ticket #3. Findings feed ticket #8 (engine adapter contract) and ticket #11 (telemetry design).
Researched 2026-12-25 against primary sources: official docs and source code of each engine, NVIDIA/Apple
platform docs. Every claim below links its source.

The seven engines: **Ollama**, **llama.cpp server**, **vLLM**, **SGLang**, **LM Studio**, **MLX**
(mlx-lm server + cubist38/mlx-openai-server), **basalt** (jesdga95/basalt).

For each engine: (1) list/load/unload models, (2) live slot/request state, (3) KV-cache / VRAM /
unified-memory utilization, (4) tok/s and throughput metrics, (5) streaming completions,
(6) cancellation of in-flight requests, (7) OpenAI-API compatibility and where it falls short.

---

## 1. Ollama

Sources: native API reference <https://github.com/ollama/ollama/blob/main/docs/api.md>,
OpenAI compatibility <https://docs.ollama.com/api/openai-compatibility.md>,
server source <https://github.com/ollama/ollama/blob/main/server/routes.go>.

| Aspect | What exists |
|---|---|
| List/load/unload | `GET /api/tags` (list local models), `GET /api/show` (model info), `GET /api/ps` (running models). No dedicated load/unload endpoint: an empty-prompt `POST /api/generate` (or `/api/chat`) with `keep_alive` loads a model into memory; the same request with `keep_alive: 0` unloads it. `keep_alive` controls post-request residency (default `5m`). Registry: `POST /api/pull`, `/api/push`, `/api/copy`, `DELETE /api/delete`. `GET /api/version`. All in [docs/api.md](https://github.com/ollama/ollama/blob/main/docs/api.md) ("Load a model", "Unload a model", "List Running Models"). |
| Live slot/request state | Only `GET /api/ps`: per loaded model `name`, `size`, `size_vram`, `expires_at`, quantization details. No per-request or per-slot state, no queue depth. |
| KV / VRAM / memory | `size_vram` (bytes in VRAM) per loaded model from `/api/ps`. No KV-cache utilization metric anywhere in the API docs. |
| tok/s / throughput | Per-request only, in the final streamed response object: `total_duration`, `load_duration`, `prompt_eval_count`, `prompt_eval_cached_count`, `prompt_eval_duration`, `eval_count`, `eval_duration`; docs give tok/s as `eval_count / eval_duration * 10^9`. Nothing aggregate; no Prometheus endpoint. |
| Streaming | Default for `/api/generate` and `/api/chat`: a stream of JSON objects, final object carries the stats; `{"stream": false}` for a single reply ([docs/api.md](https://github.com/ollama/ollama/blob/main/docs/api.md), "Streaming responses"). |
| Cancellation | No cancel endpoint. Generation runs on the HTTP request context (`client.Generate(c.Request.Context(), &req, fn)` in [server/routes.go](https://github.com/ollama/ollama/blob/main/server/routes.go)); Go's `net/http` cancels a request context when the client connection closes, so disconnect is the cancellation mechanism. |
| OpenAI compat | `POST /v1/chat/completions`, `/v1/completions`, `/v1/embeddings`, `GET /v1/models`, `POST /v1/responses` (stateless only — no `previous_response_id`/`conversation`), plus an Anthropic-compatible `/v1/messages` ([llms.txt index](https://docs.ollama.com/llms.txt), "Anthropic compatibility"). Falls short (per the compatibility checklists): no `logprobs`, no `tool_choice`, no `logit_bias`, no `user`, no `n`; chat image content must be base64-encoded (image URLs unsupported); `prompt` for completions only accepts a string; Responses has no stateful flavor. The native API is a superset (`format` JSON-schema, `think` levels, `keep_alive`, `options`). |

**Gaps for aankhd:** no metrics endpoint at all — VRAM (`size_vram`) and tok/s must be scraped from
`/api/ps` and from per-response stats; cancellation is disconnect-only; load/unload is implicit via
`keep_alive` (an adapter must remember it sent `keep_alive: 0`).

## 2. llama.cpp server

Sources: server README <https://github.com/ggml-org/llama.cpp/blob/master/tools/server/README.md>,
source <https://github.com/ggml-org/llama.cpp/tree/master/tools/server> (`server-context.cpp`,
`server-http.cpp`, `server-task.h`).

| Aspect | What exists |
|---|---|
| List/load/unload | Single-model mode: model fixed at startup (`-m`, `-hf`, …). **Router mode** (multi-model) has a full control plane: `GET /models` (list, incl. a `memory` field with per-model sizes in bytes), `POST /models/load`, `POST /models/unload`, `GET /models/sse` (real-time download/load events), `POST /models` (download), `DELETE /models` (delete), memory-based unloading (`--models-memory-margin` unloads LRU models until a new one fits), and service mode `GET /service/status`, `POST /service/spawn`, `GET /service/logs`, `POST /service/stop` (README, "Using multiple models", "Service mode"). `GET /props` reports server properties; `POST /props` changes them only with `--props`. |
| Live slot/request state | `GET /slots` (enabled by default, `--no-slots` disables): per slot `id`, `id_task`, `n_ctx`, `is_processing`, sampling `params`, `next_token` (`n_decoded`, `n_remain`); `?fail_on_no_slot=1` returns 503 when no slot is free. `GET /health` (public; 200 `{"status":"ok"}` or 503 "Loading model"). Prometheus `llamacpp:requests_processing` / `requests_deferred` gauges. |
| KV / VRAM / memory | No KV-bytes or VRAM endpoint in single-model mode. Closest: `llamacpp:n_tokens_max` (context high-water mark), router `GET /models` `memory` field + `model_memory` events on `/models/sse`, and slot prompt-cache save/restore/erase (`POST /slots/{id}?action=save|restore|erase`). VRAM itself must come from OS-level sources (NVML/nvidia-smi). |
| tok/s / throughput | `GET /metrics` (Prometheus, needs `--metrics`): `llamacpp:prompt_tokens_seconds` and `llamacpp:predicted_tokens_seconds` (average tok/s gauges), `prompt_tokens_total`, `tokens_predicted_total` + seconds counters, spec-decode draft/accepted counters, disk prompt-cache metrics. Per-completion `timings` object includes `predicted_per_second` (README, `/completion` response fields). |
| Streaming | Server-sent events on native `/completion`, OpenAI routes, and Anthropic `/v1/messages` (README, features list + endpoint sections). SSE ping interval configurable (`--sse-ping-interval`). |
| Cancellation | Client disconnect stops the stream: `should_stop` is bound to `!sock.is_open()` ([server-http.cpp](https://github.com/ggml-org/llama.cpp/blob/master/tools/server/server-http.cpp)) and the SSE loop checks it each iteration ([server-context.cpp](https://github.com/ggml-org/llama.cpp/blob/master/tools/server/server-context.cpp)). An internal `SERVER_TASK_TYPE_CANCEL` task releases the slot linked to a task id (server-context.cpp), and a `SERVER_CONTROL_ACTION_RESPONSE_CANCEL` action exists — but the HTTP control endpoint `POST /v1/chat/completions/control` currently accepts only `action: "reasoning_end"` (README; `post_control` rejects any other action in server-context.cpp). No documented HTTP cancel-by-id for arbitrary completions. |
| OpenAI compat | `GET /v1/models`, `POST /v1/completions`, `/v1/chat/completions`, `/v1/responses`, `/v1/embeddings`, `/v1/audio/speech`, token-counting routes; Anthropic `POST /v1/messages` + `/v1/messages/count_tokens`; native extras (`/completion`, `/props`, `/slots`, `/metrics`, `/tokenize`, `/detokenize`, `/apply-template`, `/reranking`, `/embedding`, `/infill`, `/tts`). The control endpoint and `/slots`/`/props`/`/metrics` are llama.cpp-specific. |

**Gaps for aankhd:** KV/VRAM bytes not exposed (pair with NVML); cancellation is disconnect-only over
plain HTTP (control endpoint is reasoning-only); router-mode `/models/load|unload` is the only real
load/unload control plane — single-model mode needs process management.

## 3. vLLM

Sources: serving docs <https://docs.vllm.ai/en/latest/serving/online_serving/>,
metrics docs <https://docs.vllm.ai/en/latest/usage/metrics/> and
<https://docs.vllm.ai/en/latest/design/metrics/>, source
<https://github.com/vllm-project/vllm/blob/main/vllm/entrypoints/serve/utils/api_utils.py>.

| Aspect | What exists |
|---|---|
| List/load/unload | Model fixed at startup (`vllm serve --model …`); **no HTTP model load/unload**. `GET /v1/models` lists served models. LoRA hot-swap: `POST /v1/load_lora_adapter`, `/v1/unload_lora_adapter` (docs: local development only). Sleep mode (`--enable-sleep-mode`): `POST /sleep`, `/wake_up`, `GET /is_sleeping`. Checkpoint APIs for external orchestrators (`--enable-sleep-mode`): `/checkpoint/prepare`, `/checkpoint/restore`, `/checkpoint/status`. Basic: `GET /version`, `GET /load` (server load metrics), `GET /health` (liveness), `GET /health_generate` (readiness — every engine rank can generate now; 503 with reason `engine_dead`/`sleeping`/`probe_timeout`/`probe_failed`). All in [serving docs](https://docs.vllm.ai/en/latest/serving/online_serving/). |
| Live slot/request state | Prometheus: `vllm:num_requests_running`, `vllm:num_requests_waiting` (+ `_by_reason`), `vllm:num_requests_swapped`, `vllm:num_preemptions`, `vllm:admission_rejections`, `vllm:watermark_requests`. |
| KV / VRAM / memory | `vllm:kv_cache_usage_perc`, `vllm:cpu_cache_usage_perc`, `vllm:prefix_cache_hits`/`queries`, `vllm:external_prefix_cache_hits`/`queries`, HiCache host-cache gauges (`hisparse_*`), `vllm:engine_sleep_state`. KV usage is a *ratio*, not bytes — pair with NVML for VRAM. |
| tok/s / throughput | `vllm:generation_tokens` (+`_total`), `vllm:avg_prompt_throughput_toks_per_s`, `vllm:prompt_tokens`/`prompt_tokens_cached`, TTFT histogram (`time_to_first_token_seconds`), `inter_token_latency_seconds`, `request_time_per_output_token_seconds`, per-request metrics (`vllm:request_*`, see [per-request metrics](https://docs.vllm.ai/en/latest/features/per_request_metrics/)), spec-decode acceptance metrics. Full list in [design/metrics](https://docs.vllm.ai/en/latest/design/metrics/). |
| Streaming | SSE on all OpenAI-compatible generation routes. |
| Cancellation | `POST /v1/responses/{response_id}/cancel`; `POST /inference/v1/abort_requests` (abort all in-flight or given `request_ids` without pausing the scheduler) with unauthenticated alias `/abort_requests` under `--tokens-only`; and route handlers are decorated to be **cancelled on client disconnect** (`cancel_on_disconnect` in [api_utils.py](https://github.com/vllm-project/vllm/blob/main/vllm/entrypoints/serve/utils/api_utils.py)). |
| OpenAI compat | Broadest of the seven: chat completions (+ batch), responses (+ cancel), embeddings, audio transcriptions/translations, realtime, rerank/score (Cohere-style), `/v1/decisions`, `/v1/systemone`; Anthropic `/v1/messages` + `/v1/messages/count_tokens` ([serving docs](https://docs.vllm.ai/en/latest/serving/online_serving/)). |

**Gaps for aankhd:** no model lifecycle over HTTP (adapter = process supervision + sleep/checkpoint
endpoints where enabled); KV/VRAM in ratios/percentages, not bytes; readiness needs `/health_generate`,
liveness `/health`.

## 4. SGLang

Sources: docs <https://docs.sglang.io/docs/basic_usage/native_api.md>,
<https://docs.sglang.io/docs/references/production_metrics.md>,
<https://docs.sglang.io/docs/basic_usage/openai_api.md>; endpoint list verified against
<https://github.com/sgl-project/sglang/blob/main/python/sglang/srt/entrypoints/http_server.py>.

| Aspect | What exists |
|---|---|
| List/load/unload | Model fixed at startup; **no HTTP model load/unload**. `GET /model_info` (deprecated alias `/get_model_info`) reports model path, served name, capabilities; multi-model routing is a separate component (sgl-router, [DP/DPA/router guide](https://docs.sglang.io/docs/advanced_features/dp_dpa_router_guide.md)). Weight hot-swap: `/update_weights_from_disk` (+ `_from_distributed`, `_from_ipc`, `_from_tensor`), `/begin_weight_update`//`end_weight_update`, `/update_weight_version`, `/get_weights_by_name`. Memory control: `/release_memory_occupation`, `/resume_memory_occupation`. LoRA: `/load_lora_adapter`, `/unload_lora_adapter`. Admin endpoints (weight updates, `/flush_cache` once a key is set) require `SGLANG_ADMIN_API_KEY` / `--admin-api-key` — separate from `--api-key` ([native API docs](https://docs.sglang.io/docs/basic_usage/native_api.md); endpoint registrations in [http_server.py](https://github.com/sgl-project/sglang/blob/main/python/sglang/srt/entrypoints/http_server.py)). |
| Live slot/request state | `GET /server_info` (deprecated `/get_server_info`): CLI arguments, token limits, memory pool sizes. Health: `/health` (also generates a token by default), `/health_generate`, `/ping`, `/ready`. |
| KV / memory | Prometheus `sglang:token_usage` (token usage gauge) and `sglang:cache_hit_rate` (radix prefix cache); `/flush_cache` (flush radix cache, `?timeout=` to wait for idle); `/get_hicache_l3_cache_layout`. VRAM bytes not exposed — use NVML. |
| tok/s / throughput | `--enable-metrics` Prometheus: `sglang:prompt_tokens_total`, `sglang:generation_tokens_total`, TTFT histogram (`time_to_first_token_seconds`), inter-token-latency histogram, scheduler gauges labelled `model_name`, `engine_type`, ranks ([production metrics](https://docs.sglang.io/docs/references/production_metrics.md)). |
| Streaming | SSE on `/generate` and the OpenAI routes; invalid sampling params with `stream=true` come back as HTTP 400 before the stream opens ([completions docs](https://docs.sglang.io/docs/basic_usage/openai_api_completions.md)). |
| Cancellation | `POST /abort_request` with `{"rid": …}` or `{"abort_all": true}` ([http_server.py](https://github.com/sgl-project/sglang/blob/main/python/sglang/srt/entrypoints/http_server.py)); also `/pause_generation` and `/continue_generation`. |
| OpenAI compat | `/v1/chat/completions`, `/v1/completions`, `/v1/embeddings`, `/v1/models`, `/v1/responses` (+ `/{id}`, + `/{id}/cancel`), `/v1/rerank`, `/v1/score`, `/v1/classify`, `/v1/decisions`, `/v1/systemone`, `/v1/audio/transcriptions`, `/v1/realtime`, Anthropic `/v1/messages` + `/v1/messages/count_tokens`, Cohere `/v2/embed`; **also Ollama-compatible** `/api/generate`, `/api/chat`, `/api/tags`, `/api/show`. Extensions via `extra_body`: `return_meta_info`, `routed_experts`, flat logprobs/masks ([OpenAI API docs](https://docs.sglang.io/docs/basic_usage/openai_api.md)). |

**Gaps for aankhd:** no lifecycle endpoints (process supervision + weight-update APIs instead);
admin surface gated by a *second* key; KV usage is a ratio; memory-occupation release/resume is an
unusual but useful knob for a homelab that shares GPUs.

## 5. LM Studio (local server)

Sources: REST API docs <https://lmstudio.ai/docs/developer/rest/endpoints>,
<https://lmstudio.ai/docs/developer/rest/load>, <https://lmstudio.ai/docs/developer/rest/unload>,
<https://lmstudio.ai/docs/developer/rest/list>, <https://lmstudio.ai/docs/developer/rest/streaming-events>,
<https://lmstudio.ai/docs/developer/rest/quickstart>,
<https://lmstudio.ai/docs/developer/openai-compat>, changelog <https://lmstudio.ai/docs/developer/api-changelog>.

| Aspect | What exists |
|---|---|
| List/load/unload | **v1 REST API** (LM Studio 0.4.0+): `GET /api/v1/models` (catalog + `loaded_instances` with per-instance `config`: context_length, eval_batch_size, flash_attention, `offload_kv_cache_to_gpu`, …), `POST /api/v1/models/load` (returns `instance_id`, `load_time_seconds`, `status`, applied `load_config`), `POST /api/v1/models/unload` (by `instance_id`), `POST /api/v1/models/download` + download-status. Chat requests auto-load the model if not loaded ([quickstart](https://lmstudio.ai/docs/developer/rest/quickstart)). Idle TTL / auto-evict for API-loaded models ([changelog](https://lmstudio.ai/docs/developer/api-changelog), "Idle TTL and Auto Evict"). **v0 REST API**: `GET /api/v0/models`, `GET /api/v0/models/{model}` ([endpoints](https://lmstudio.ai/docs/developer/rest/endpoints)). |
| Live slot/request state | `loaded_instances` inside `GET /api/v1/models`. No per-request/slot state endpoint, no Prometheus. |
| KV / VRAM / memory | Load config exposes `offload_kv_cache_to_gpu` (a knob, not a metric). No runtime KV/VRAM metrics endpoint. |
| tok/s / throughput | v0 generation responses include `usage` (`prompt_tokens`, `completion_tokens`, `total_tokens`) plus **`tokens_per_second`** and **`time_to_first_token`** ([endpoints doc](https://lmstudio.ai/docs/developer/rest/endpoints)). v1 streaming emits `prompt_processing.start/progress/end` events; `chat.end` carries the aggregated result. |
| Streaming | v1 `POST /api/v1/chat` with `stream: true` emits named SSE events: `chat.start`, `model_load.start/progress/end`, `prompt_processing.*`, `reasoning.*`, `tool_call.*`, `message.*`, `error`, `chat.end` ([streaming events](https://lmstudio.ai/docs/developer/rest/streaming-events)). Model-load progress is observable — rare among the seven. |
| Cancellation | **Not documented anywhere** — no cancel endpoint, no disconnect semantics stated. Gap. |
| OpenAI compat | `GET /v1/models`, `POST /v1/chat/completions`, `/v1/completions`, `/v1/embeddings`, `/v1/responses`, `/v1/decisions`, plus Anthropic-compatible `POST /v1/messages` ([openai-compat](https://lmstudio.ai/docs/developer/openai-compat); [changelog](https://lmstudio.ai/docs/developer/api-changelog)). Auth: server has **no auth by default**; optional `Authorization: Bearer $LM_API_TOKEN` ([quickstart](https://lmstudio.ai/docs/developer/rest/quickstart)). Under the hood: llama.cpp runtime, or MLX on Apple Silicon ([llms.txt](https://lmstudio.ai/llms.txt)). |

**Gaps for aankhd:** no metrics endpoint at all; tok/s only per-request (v0) or derived from SSE events;
no cancellation story; load/unload is solid (v1 API) but the server is a desktop app process, so
supervision differs from a headless engine.

## 6. MLX (mlx-lm server, mlx-openai-server)

Sources: mlx-lm server docs <https://github.com/ml-explore/mlx-lm/blob/main/mlx_lm/SERVER.md>,
<https://github.com/ml-explore/mlx-lm/blob/main/mlx_lm/SERVER_V2.md>, server source
<https://github.com/ml-explore/mlx-lm/blob/main/mlx_lm/server.py>;
cubist38/mlx-openai-server <https://github.com/cubist38/mlx-openai-server>.

### mlx-lm `mlx_lm.server` / `mlx_lm.server_v2`

| Aspect | What exists |
|---|---|
| List/load/unload | One model at startup (`--model`); the request field `model` may name another local path or HF repo, and the server loads/unloads around it (`ModelProvider.load`/`reset` in [server.py](https://github.com/ml-explore/mlx-lm/blob/main/mlx_lm/server.py); `model` request field in [SERVER.md](https://github.com/ml-explore/mlx-lm/blob/main/mlx_lm/SERVER.md)). `GET /v1/models` lists **locally cached** HF repos that look like MLX models (server.py `handle_models_request`). `GET /health` → 200 `{"status":"ok"}` / 503 otherwise. No dedicated load/unload endpoints. Docs warn: "not recommended for production" (SERVER.md). |
| Live slot/request state | None. |
| KV / VRAM / memory | No telemetry. KV cache *quantization* exists as a launch flag (`--kv-bits`, saves memory; disables batching — SERVER.md). Unified-memory usage must come from OS-level sources (§ macOS below). |
| tok/s / throughput | Responses carry `usage` (`prompt_tokens`, `completion_tokens`, `total_tokens`) — tok/s must be computed client-side from wall time. No metrics endpoint. |
| Streaming | `stream: true` sends OpenAI-shaped chunks (SERVER.md request/response fields). |
| Cancellation | Not documented; no cancel endpoint. |
| OpenAI compat | v1 server: `/v1/chat/completions`, `/v1/completions`, `/chat/completions` (legacy), `/v1/models`, `/health` (server.py routes; SERVER.md). `server_v2` (experimental): `/v1/chat/completions`, `/v1/completions`, `/v1/models`, `/health`, **plus Anthropic** `/v1/messages` + `/v1/messages/count_tokens`, decode batching (`--decode-concurrency`), multi-machine via `mlx.launch` ([SERVER_V2.md](https://github.com/ml-explore/mlx-lm/blob/main/mlx_lm/SERVER_V2.md)). v2 drops speculative decoding, images, KV quantization, per-request models vs v1. |

### cubist38/mlx-openai-server

FastAPI server for MLX models on Apple Silicon ([README](https://github.com/cubist38/mlx-openai-server)).
Endpoints: `GET /v1/models`, `POST /v1/chat/completions`, `/v1/responses`, `/v1/images/generations`,
`/v1/images/edits`, `/v1/embeddings`, `/v1/audio/transcriptions` — model types `lm`, `multimodal`,
`image-generation`, `image-edit`, `embeddings`, `whisper`. Model fixed at startup (`--model-path`,
`--model-type`); batching/caching knobs (`--decode-concurrency`, `--prompt-concurrency`,
`--prefill-step-size`, `--prompt-cache-size`, `--max-bytes`, `--kv-bits`, draft model). **No metrics,
no health, no load/unload, no cancellation endpoints documented.**

**Gaps for aankhd:** the weakest control/telemetry surface of the seven. aankhd must approximate
everything: tok/s from `usage` + client wall-clock; memory from OS tools; load/unload = process
management (or the per-request `model` field in mlx-lm v1); cancellation = disconnect (undocumented).

## 7. basalt (jesdga95/basalt)

Sources: README <https://github.com/jesdga95/basalt>, API reference
<https://github.com/jesdga95/basalt/blob/main/docs/api.md>, running docs
<https://github.com/jesdga95/basalt/blob/main/docs/running.md>, sizing metrics
<https://github.com/jesdga95/basalt/blob/main/docs/metrics.md>.
NVIDIA Blackwell (sm_120/sm_121) inference engine, C++; MoE experts spill to system RAM.

| Aspect | What exists |
|---|---|
| List/load/unload | Config `basalt_config.json` (version 2: `models[]` with path, `alias`, `gpu`, `kv`, `max-context`; `server.port`) — README quick start. HTTP: `GET /v1/models`, `GET /v1/models/{model}`; `POST /v1/load`, `/v1/unload`; web-port variants `/models/load`, `/models/unload`; `POST /sleep` + `POST /wake` (whole server or `{"model": NAME}`; frees VRAM via the driver checkpoint, keeps process/RAM/conversations), `POST /pause` (refuses new inference with 503 + `Retry-After`; `{"unload": true}` releases models), `--idle-sleep`. Rejected controls return status + `reason` (`409 busy`, `501 unsupported`, `503 no ram`, `503 not loaded`). All in [api.md](https://github.com/jesdga95/basalt/blob/main/docs/api.md) and [running.md](https://github.com/jesdga95/basalt/blob/main/docs/running.md) ("External GPU ownership", "Sleep"). |
| Live slot/request state | `GET /slots` (per running slot: `started`, `path`, `prompt_ms`), `GET /status`, `GET /v1/status` (`context.elastic_kv_ceiling`, `vram.pending/applied/error`, `external_sleep`), `GET /props`; console `live` line every 2 s with per-slot `t/s` and `total`; stats page + `/api/monitor`, `/api/state/stream`, `/api/logs` (running.md "The console log", "The stats page"). |
| KV / VRAM / memory | Richest of the seven. Prometheus/JSON `GET /metrics`: `basalt_kv_cache_used_tokens`, `basalt_kv_cache_capacity_tokens` (elastic KV), `*_peak` high-water gauges, `basalt_gpu_memory_part_bytes{part="kv"}`, `basalt_gpu_memory_used_bytes{gpu,name}` / `basalt_gpu_memory_total_bytes` (sampled 1/s), `basalt_ram_experts_bytes`, expert-tier lookups (`basalt_expert_lookups_total{tier=vram|peer|bus|ram|ssd}`), `history.gpus[]` per card: `util`, `power`, `temp`, `mem_used`, `pcie_rx_mb`, `pcie_tx_mb` (60 samples @ 1 s), `hardware` clocks + throttle reasons, KV refusal counters (`basalt_kv_refused_total{reason}`), preemption gauges/counters ([metrics.md](https://github.com/jesdga95/basalt/blob/main/docs/metrics.md); running.md). Controls: `POST /v1/vram` (lend/reserve VRAM), `POST /v1/cache/clear`, `POST /v1/trace` (flight-recorder dump, `--trace-ring`). Health: `GET /health` carries `load.percent` and `load.gib` during startup loads; `--health-loading 503` makes it answer 503 with `progress` + `Retry-After` (running.md "Start-up"). |
| tok/s / throughput | Per-request `timings` object: `prompt_ms`, `decode_ms`, `decode_windows`, `decode_window_tokens`, `read_ms`, `read_per_second`, draft counts (`draft_n`, `draft_n_accepted`) — running.md "Request timing fields". Console `done` line: `tg=119.6t/s`, prompt-read rate, `ttft`, draft `acc`, cache `hit`, `pcie` share. `/metrics` JSON carries latency histograms, draft acceptance overall + per position, expert lookups by tier, conversation-cache and engine-state figures; Prometheus text on `Accept: text/plain` or `?format=prometheus` (running.md "The stats page"). `basalt_requests_finished_total{finished_reason}`, `basalt_request_queue_time_seconds` histogram, `/api/pricing`, `/api/totals-reset`. |
| Streaming | `stream: true` answers `text/event-stream`, "each API in its own event shape"; `POST /v1/completions/stream` is an NDJSON **streaming-input** session (chunks feed the running generation; SSE out) — [api.md](https://github.com/jesdga95/basalt/blob/main/docs/api.md). |
| Cancellation | Request `end` reasons are `stop`, `length`, `cancelled`, `disconnect`, `error` (running.md console log) — i.e. client disconnect cancels, and an explicit cancel state exists. `POST /v1/answer_now` is a control (force the answer). No documented cancel-by-request-id endpoint. |
| OpenAI compat | `POST /v1/chat/completions`, `/v1/completions`, `/v1/responses`; Anthropic `/v1/messages` + `/v1/messages/count_tokens`; OpenAI-exceeding fields (`thinking`, reasoning-effort tiers, `repetition_penalty`, `penalty_last_n`, `session_id`) named per-route schemas; **KoboldCpp-compatible** routes (`/api/v1/generate`, `/api/extra/generate/stream`, `/api/extra/tokencount`) and llama.cpp `/apply-template`; OpenAPI 3.1 at `/openapi.json` (Swagger `/docs`, ReDoc `/redoc`); auth via `--api-key` (`Authorization: Bearer` or `x-api-key`); dual ports: `--web-port` (UI + model controls) and `--port` (API, Anthropic, Kobold, tokenizer, `/metrics`, `/props`, `/slots`) — api.md + running.md "The page on its own port". |

**Gaps for aankhd:** per-request tok/s lives in `timings`/console rather than Prometheus counters
(aggregate counters exist for tokens/latency but not a tok/s gauge like llama.cpp's); control plane is
split across two ports; Prometheus names are basalt-specific (relabelling needed for a shared dashboard).

---

## Per-engine comparison table

| | Ollama | llama.cpp | vLLM | SGLang | LM Studio | MLX (mlx-lm) | basalt |
|---|---|---|---|---|---|---|---|
| List models | `/api/tags`, `/api/ps` | `/models` (router), `/v1/models` | `/v1/models` | `/v1/models`, `/model_info` | `/api/v1/models` (+`loaded_instances`), `/v1/models` | `/v1/models` (cached HF repos only) | `/v1/models`, `/v1/models/{m}` |
| Load model | implicit: empty-prompt gen + `keep_alive` | router `POST /models/load` | ✗ (startup; sleep/checkpoint APIs) | ✗ (startup; weight-update APIs) | `POST /api/v1/models/load` | per-request `model` field (v1) | `POST /v1/load`, `/models/load` |
| Unload model | `keep_alive: 0` | router `POST /models/unload` | ✗ | ✗ (`/release_memory_occupation` partial) | `POST /api/v1/models/unload` | ✗ | `POST /v1/unload`, `/models/unload`, `/sleep` |
| Live request state | ✗ (`/api/ps` only) | `GET /slots`, `/metrics` gauges | `num_requests_*` metrics | `/server_info`, metrics | ✗ | ✗ | `/slots`, `/v1/status`, `/metrics` |
| KV utilization | ✗ | watermark (`n_tokens_max`) | `kv_cache_usage_perc` (ratio) | `token_usage`, `cache_hit_rate` (ratios) | ✗ | ✗ | `kv_cache_used_tokens`/`capacity_tokens` (absolute) |
| VRAM / memory | `/api/ps size_vram` | router `/models` memory field | ratio only → NVML | ✗ → NVML | ✗ | ✗ → Metal/OS | `gpu_memory_used/total_bytes`, per-card util/power/temp/PCIe |
| tok/s | per-response stats (`eval_count`/`eval_duration`) | per-completion `timings` + Prometheus gauges | rich Prometheus + per-request | Prometheus counters + TTFT/ITL | per-response `tokens_per_second`, `time_to_first_token` (v0); SSE events (v1) | `usage` only → client-side | per-request `timings` + console `t/s` + histograms |
| Aggregate metrics endpoint | ✗ | `/metrics` (Prometheus, `--metrics`) | `/metrics` (Prometheus) | `/metrics` (Prometheus, `--enable-metrics`) | ✗ | ✗ | `/metrics` (JSON + Prometheus) |
| Streaming | native JSON stream (default) + OpenAI SSE | SSE (native/OpenAI/Anthropic) | SSE | SSE | v1 SSE named events + OpenAI stream | `stream: true` chunks | SSE per API + NDJSON streaming-input sessions |
| Cancellation | disconnect only | disconnect stops stream; HTTP control = `reasoning_end` only | `/v1/responses/{id}/cancel`, `/abort_requests`, disconnect-cancel decorator | `POST /abort_request`, `/pause_generation` | ✗ undocumented | ✗ | disconnect (`end=cancelled/disconnect`), `/v1/answer_now` |
| OpenAI compat | subset (no logprobs/tool_choice/n; stateless Responses) | broad + Anthropic + native extras | broadest + Anthropic | broadest + Anthropic + Ollama-compat | subset + Anthropic `/v1/messages` | chat/completions/models/health (+Anthropic in v2); cubist38 adds responses/images/embeddings/whisper | OpenAI + Anthropic + KoboldCpp + llama.cpp-compat routes |
| Health/readiness | `/api/version` (no dedicated health) | `/health` (503 while loading) | `/health`, `/health_generate` | `/health`, `/health_generate`, `/ping`, `/ready` | ✗ (server toggle) | `/health` (v1+v2) | `/health` (+`load.percent`, optional 503-while-loading) |

## OS-level metric sources

### Linux — NVIDIA GPUs

- **NVML** (C library, in the driver): per-device memory (`nvmlDeviceGetMemoryInfo`: total/free/used),
  utilization (`nvmlDeviceGetUtilizationRates`: gpu + memory), power (`nvmlDeviceGetPowerUsage`),
  temperature (`nvmlDeviceGetTemperature`), clocks (`nvmlDeviceGetClockInfo`), sampled history
  (`nvmlDeviceGetSamples`), energy (`nvmlDeviceGetTotalEnergyConsumption`), per-process GPU use
  (`nvmlDeviceGetComputeRunningProcesses`, `nvmlDeviceGetGraphicsRunningProcesses`), PCI info.
  Function reference: <https://docs.nvidia.com/deploy/nvml-api/api/group__nvmlDeviceQueries.html>.
  This is the right source for aankhd on Linux: in-process, no daemon, per-device + per-process.
- **nvidia-smi** (CLI): same data via `--query-gpu=<field>[,format=csv]` (full field list from
  `--help-query-gpu`); default summary shows `Memory-Usage`, `GPU-Util`, power/temperature columns.
  <https://docs.nvidia.com/deploy/nvidia-smi/>. Good fallback / quick probe; spawning a process per
  scrape is heavier than NVML bindings.
- **DCGM** (NVIDIA Data Center GPU Manager): field IDs in
  <https://github.com/NVIDIA/DCGM/blob/master/dcgmlib/dcgm_fields.h> — `DCGM_FI_DEV_GPU_UTIL` (203,
  deprecated in favour of `DCGM_FI_DEV_GPU_UTIL_RATIO`), `DCGM_FI_DEV_MEM_COPY_UTIL` (204),
  `DCGM_FI_DEV_FB_FREE` (251 → `…_BYTES`), `DCGM_FI_DEV_FB_USED` (252 → `…_BYTES`, ratio 254),
  `DCGM_FI_DEV_SM_CLOCK` (100), `DCGM_FI_DEV_MEM_CLOCK` (101), `DCGM_FI_DEV_GPU_TEMP` (150),
  `DCGM_FI_DEV_MEMORY_TEMP` (140), `DCGM_FI_DEV_POWER_USAGE` (→ `BOARD_POWER_WATTS`, 155), NVLink
  TX/RX bytes (totals + per-second). **dcgm-exporter** republishes these as Prometheus metrics
  (<https://github.com/NVIDIA/dcgm-exporter>, default counters
  <https://github.com/NVIDIA/dcgm-exporter/blob/main/etc/default-counters.csv>, metric reference
  <https://docs.nvidia.com/datacenter/dcgm/latest/reference/dcgm-exporter-metrics.html>).
  Verdict for a homelab: DCGM/exporter is datacenter-grade (daemon, field groups); NVML or nvidia-smi
  is enough per Node.

### macOS — Apple Silicon

- **Metal / unified memory**: `MTLDevice.hasUnifiedMemory` ("whether the GPU shares all of its memory
  with the CPU"), `MTLDevice.currentAllocatedSize` ("the total amount of memory, in bytes, the GPU
  device is using for all of its resources"), `MTLDevice.recommendedMaxWorkingSetSize` (approximate
  allocation ceiling before performance suffers):
  <https://developer.apple.com/documentation/metal/mtldevice/hasunifiedmemory>,
  <https://developer.apple.com/documentation/metal/mtldevice/currentallocatedsize>,
  <https://developer.apple.com/documentation/metal/mtldevice/recommendedmaxworkingsetsize>.
  Caveat: `currentAllocatedSize` is per *process* — aankhd sees its own allocations, not the engine
  process's. Per-engine memory on macOS must come from the engine itself or from OS tooling below.
- **Memory pressure**: `DispatchSource.makeMemoryPressureSource(eventMask:queue:)` +
  `DispatchSourceMemoryPressure` protocol — monitors system memory pressure (normal/warning/critical):
  <https://developer.apple.com/documentation/dispatch/dispatchsource/makememorypressuresource(eventmask:queue:)>,
  <https://developer.apple.com/documentation/dispatch/dispatchsourcememorypressure>,
  <https://developer.apple.com/documentation/dispatch/dispatch_source_memorypressure_flags_t>;
  context in "Responding to low-memory warnings"
  (<https://developer.apple.com/documentation/xcode/responding-to-low-memory-warnings>).
- **CLI tools** (man pages ship with macOS; no official online docs — verify on-node with `man`):
  `powermetrics` (GPU power / HW active-resident cycles on Apple Silicon, needs sudo), `vm_stat`
  (page stats), `memory_pressure` (pressure level + swap stats), `sysctl` (`hw.memsize`,
  `vm.swapusage`, per-process `vmmap`-adjacent stats via `proc_info`). These are the practical source
  for system-wide memory on a Node where engines refuse to report.

## What aankhd would have to scrape or approximate (gaps)

1. **Aggregate GPU metrics are everyone's gap except basalt.** Only basalt reports per-card util /
   power / temperature / VRAM / PCIe in its own `/metrics`. For Ollama, llama.cpp, vLLM, SGLang, LM
   Studio and MLX, aankhd must scrape OS-level sources: NVML (Linux+NVIDIA), nvidia-smi/DCGM
   (fallback/fleet), Metal `currentAllocatedSize` + `memory_pressure`/`powermetrics` (macOS).
2. **KV-cache utilization is a ratio almost everywhere** (vLLM `kv_cache_usage_perc`, SGLang
   `token_usage`) or a watermark (llama.cpp `n_tokens_max`); only basalt gives absolute
   used/capacity tokens. Ollama, LM Studio, MLX expose nothing — aankhd approximates via OS memory.
3. **tok/s provenance differs per engine**: per-response stats (Ollama, LM Studio v0, MLX `usage`),
   per-completion timings (llama.cpp, basalt), Prometheus counters/gauges (vLLM, SGLang, llama.cpp
   with `--metrics`). A common telemetry schema needs a normalize step; MLX and Ollama have no
   aggregate series at all, so aankhd must accumulate from response objects.
4. **Cancellation is inconsistent.** Explicit HTTP cancel exists only in vLLM (responses cancel +
   abort_requests) and SGLang (`/abort_request`). llama.cpp, Ollama, basalt and MLX rely on client
   disconnect (llama.cpp/basalt document or code-verify this; Ollama via request context; MLX
   undocumented). LM Studio documents nothing. The adapter contract must define a common
   "cancel Run step" semantic that degrades to closing the stream.
5. **Model lifecycle split**: real load/unload APIs exist for Ollama (keep_alive), llama.cpp router
   mode, LM Studio (v1 API) and basalt; vLLM, SGLang and MLX fix the model at startup (vLLM adds
   sleep/checkpoint endpoints behind flags; SGLang adds weight-update + memory-occupation APIs).
   The adapter contract needs both shapes: HTTP lifecycle where available, process supervision
   elsewhere.
6. **Health/readiness vocabulary differs**: 200/503 loading (llama.cpp), liveness vs generation
   readiness (vLLM `/health` vs `/health_generate`, SGLang same), load progress (basalt
   `/health` `load.percent`, LM Studio `model_load.*` SSE events), bare process up (Ollama, MLX).
7. **Auth heterogeneity**: basalt `--api-key` (Bearer/x-api-key), SGLang `--api-key` + separate
   admin key, llama.cpp `--api-key`, vLLM `--api-key`, LM Studio optional token, Ollama ignores the
   key, MLX none. aankhd's pairing/auth design (ticket #7) must not assume one scheme.
8. **Prometheus is a minority format**: llama.cpp (opt-in), vLLM, SGLang (opt-in), basalt (JSON +
   Prometheus). Ollama, LM Studio, MLX have nothing — aankhd-side collection from response
   payloads is mandatory for half the engine set.

## Implications for aankh

- **Ticket #8 (engine adapter contract)**: the contract should require of every adapter:
  `list_models`, `load`/`unload` (HTTP where the engine has it, process supervision otherwise —
  vLLM/SGLang/MLX), `health`/`readiness` (mapped onto each engine's vocabulary), `cancel` (explicit
  endpoint where it exists, stream-close elsewhere), and a `metrics` pull that returns a normalized
  record (requests running/waiting, KV usage, tok/s, VRAM) assembled from whatever the engine
  exposes plus OS-level probes (NVML on Linux NVIDIA, Metal/memory-pressure on macOS). Per-engine
  notes above are the acceptance checklist for each of the seven adapters.
- **Ticket #11 (telemetry design)**: retention/scraping design should assume two collection paths —
  Prometheus scrape for llama.cpp/vLLM/SGLang/basalt, and response-object accumulation for
  Ollama/LM Studio/MLX — unified into aankh's own metric names; KV/VRAM in absolute bytes where the
  engine provides them and ratio×capacity approximations elsewhere; high-water-mark style gauges
  (basalt's `*_peak` pattern) are worth copying because they survive restarts and need no history.