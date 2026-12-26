#!/usr/bin/env python3
"""Fake engine for the adapter contract conformance harness.

Presents the control/telemetry shape of one engine profile (--engine) so each of the seven
v0.1 profiles plus the generic fallback can pass the per-engine acceptance checklist from
docs/research/engine-control-telemetry-apis.md. Also serves `/__harness/*` endpoints the
tests drive directly. Stdlib only — no packaging impact, runs under plain `cargo nextest`.
This is a test double, never a product artifact.

Determinism knobs (all CLI):
  --engine NAME           engine shape to present (basalt, ollama, llama.cpp, vllm, sglang,
                          lmstudio, mlx, generic); unknown flags are ignored so the adapter's
                          per-profile spawn injection (--port, -m, serve, --model, ...) passes through
  --router                llama.cpp router mode (/models control plane, /v1/models = loaded only)
  --models alpha,beta     model ids to list (merged with the generated config's models)
  --load-delay SECONDS    how long a load takes before the model is loaded
  --stream-chunks N       SSE chunks per streaming completion
  --stream-delay SECONDS  pause between chunks (gives mid-stream aborts a window)
  --kv-used / --kv-capacity   canned KV values (basalt token gauges; ratio for vllm/sglang)
  --slots N               slot row count (drives basalt/llama.cpp request state)
  --waiting N             vllm:num_requests_waiting gauge value
  --api-key KEY           require `Authorization: Bearer KEY` on engine APIs
  --state FILE            JSON written at boot: pid, engines_started (restart counting)
"""

import argparse
import json
import os
import signal
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ENGINES = ("basalt", "ollama", "llama.cpp", "vllm", "sglang", "lmstudio", "mlx", "generic")

ARGS = None
PORT = 0
ENGINE = "basalt"
LOCK = threading.Lock()
STATE = {
    "loaded": set(),
    "loading": None,  # {"model": str, "started": float, "delay": float}
    "cancelled": 0,
    "requests": 0,
    "slots_busy": 0,
}
INSTANCES = {}  # lmstudio instance_id -> model
INSTANCE_SEQ = 0
ENGINES_STARTED = 0


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--config", default=None, help="generated basalt_config.json path")
    parser.add_argument("--port", type=int, default=0, help="listen port (0 = ephemeral)")
    parser.add_argument("--api-key", default=None, help="require this bearer token on engine APIs")
    parser.add_argument("--state", default=None, help="JSON state file written at boot")
    parser.add_argument("--models", default="", help="comma-separated model ids to list")
    parser.add_argument("--engine", default="basalt", choices=ENGINES, help="engine shape to present")
    parser.add_argument("--router", action="store_true", help="llama.cpp router mode")
    parser.add_argument("--stream-chunks", type=int, default=5)
    parser.add_argument("--stream-delay", type=float, default=0.05)
    parser.add_argument("--load-delay", type=float, default=1.0)
    parser.add_argument("--kv-used", type=int, default=4096)
    parser.add_argument("--kv-capacity", type=int, default=8192)
    parser.add_argument("--slots", type=int, default=0, help="slot row count")
    parser.add_argument("--waiting", type=int, default=0, help="vllm waiting-requests gauge")
    args, _unknown = parser.parse_known_args()
    return args


def model_ids():
    """Model ids: explicit --models first, then the generated config's (alias or basename)."""
    ids = []
    if ARGS.models:
        ids.extend(name.strip() for name in ARGS.models.split(",") if name.strip())
    if ARGS.config and os.path.exists(ARGS.config):
        try:
            with open(ARGS.config, encoding="utf-8") as handle:
                config = json.load(handle)
            for entry in config.get("models", []):
                alias = entry.get("alias")
                path = entry.get("path", "")
                ids.append(alias if alias else os.path.basename(path))
        except (OSError, ValueError):
            pass
    seen = set()
    unique = []
    for name in ids:
        if name not in seen:
            seen.add(name)
            unique.append(name)
    return unique


def loaded_names():
    with LOCK:
        return set(STATE["loaded"])


def loading_percent():
    with LOCK:
        loading = STATE["loading"]
        if not loading:
            return None
        elapsed = time.time() - loading["started"]
        delay = max(loading["delay"], 0.001)
        return min(99.0, elapsed / delay * 100.0)


def is_loading(model):
    with LOCK:
        loading = STATE["loading"]
        return bool(loading and loading["model"] == model)


def begin_load(model):
    with LOCK:
        STATE["loading"] = {"model": model, "started": time.time(), "delay": ARGS.load_delay}


def finish_load(model, delay):
    time.sleep(delay)
    with LOCK:
        if STATE["loading"] and STATE["loading"]["model"] == model:
            STATE["loading"] = None
            STATE["loaded"].add(model)


def start_load(model):
    """Kick a delayed load; returns False when the model is already loaded or loading."""
    with LOCK:
        if model in STATE["loaded"] or (STATE["loading"] and STATE["loading"]["model"] == model):
            return False
    begin_load(model)
    threading.Thread(target=finish_load, args=(model, ARGS.load_delay), daemon=True).start()
    return True


def stop_load(model):
    with LOCK:
        STATE["loading"] = None
        STATE["loaded"].discard(model)


def kv_ratio():
    capacity = max(ARGS.kv_capacity, 1)
    return min(ARGS.kv_used, capacity) / capacity


def completion_extras():
    """Per-engine response statistics: basalt timings, llama.cpp native timings, else usage only."""
    if ENGINE == "basalt":
        return {"timings": {"prompt_ms": 500, "decode_ms": 1000}}
    if ENGINE == "llama.cpp":
        return {"timings": {"prompt_n": 64, "prompt_ms": 500, "predicted_n": 128, "predicted_ms": 1000}}
    return {}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.0"

    def log_message(self, fmt, *args):
        pass  # tests read state through endpoints, not logs

    # --- plumbing ---

    def _send_json(self, status, payload):
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_text(self, status, text):
        body = text.encode()
        self.send_response(status)
        self.send_header("Content-Type", "text/plain")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self):
        length = int(self.headers.get("Content-Length", 0))
        raw = self.rfile.read(length) if length else b""
        try:
            return json.loads(raw) if raw else {}
        except ValueError:
            return {}

    def _authorized(self):
        if not ARGS.api_key:
            return True
        return self.headers.get("Authorization", "") == f"Bearer {ARGS.api_key}"

    def _openai_models(self, state_of=None):
        """OpenAI-shaped /v1/models listing; state_of(name) -> bool when the engine reports one."""
        loaded = loaded_names()
        data = []
        for name in model_ids():
            entry = {"id": name, "object": "model"}
            if state_of is not None:
                entry["loaded"] = state_of(name)
            else:
                entry["loaded"] = name in loaded
            data.append(entry)
        self._send_json(200, {"object": "list", "data": data})

    def _loading_health(self, basalt_percent):
        """503 while a load runs: basalt carries load.percent, the rest carry a plain error."""
        percent = loading_percent()
        if percent is None:
            self._send_json(200, {"status": "ok"})
        elif basalt_percent:
            self._send_json(503, {"status": "loading", "load": {"percent": percent}})
        else:
            self._send_json(503, {"status": "loading", "error": "loading model"})

    # --- routes ---

    def do_GET(self):
        if self.path == "/__harness/state":
            with LOCK:
                payload = {
                    "cancelled": STATE["cancelled"],
                    "requests": STATE["requests"],
                    "loaded": sorted(STATE["loaded"]),
                    "loading": STATE["loading"]["model"] if STATE["loading"] else None,
                    "pid": os.getpid(),
                    "engines_started": ENGINES_STARTED,
                }
            self._send_json(200, payload)
            return
        if self.path == "/__harness/config":
            try:
                with open(ARGS.config, encoding="utf-8") as handle:
                    config = json.load(handle)
                self._send_json(200, {"config": config})
            except (OSError, ValueError) as error:
                self._send_json(500, {"error": str(error)})
            return
        if not self._authorized():
            self._send_json(401, {"error": "unauthorized"})
            return
        if ENGINE == "basalt":
            self._basalt_get()
        elif ENGINE == "ollama":
            self._ollama_get()
        elif ENGINE == "llama.cpp":
            self._llama_cpp_get()
        elif ENGINE == "vllm":
            self._vllm_get()
        elif ENGINE == "sglang":
            self._sglang_get()
        elif ENGINE == "lmstudio":
            self._lm_studio_get()
        elif ENGINE == "mlx":
            self._mlx_get()
        else:
            self._generic_get()

    def do_POST(self):
        if self.path == "/__harness/crash":
            # Immediate, unflushed death: the harness tests crash isolation with it.
            os._exit(1)
        if not self._authorized():
            self._send_json(401, {"error": "unauthorized"})
            return
        if self.path in ("/v1/chat/completions", "/v1/completions"):
            self._completion()
            return
        if ENGINE == "basalt":
            self._basalt_post()
        elif ENGINE == "ollama":
            self._ollama_post()
        elif ENGINE == "llama.cpp":
            self._llama_cpp_post()
        elif ENGINE == "lmstudio":
            self._lm_studio_post()
        else:
            self._send_json(404, {"error": "not_found"})

    # --- basalt ---

    def _basalt_get(self):
        if self.path == "/health":
            self._loading_health(True)
        elif self.path == "/v1/models":
            self._openai_models()
        elif self.path == "/metrics":
            with LOCK:
                used, capacity = ARGS.kv_used, ARGS.kv_capacity
            text = (
                "# HELP basalt_kv_cache_used_tokens Tokens held by the KV cache.\n"
                "# TYPE basalt_kv_cache_used_tokens gauge\n"
                f"basalt_kv_cache_used_tokens {used}\n"
                "# HELP basalt_kv_cache_capacity_tokens KV cache capacity in tokens.\n"
                "# TYPE basalt_kv_cache_capacity_tokens gauge\n"
                f"basalt_kv_cache_capacity_tokens {capacity}\n"
                "# HELP basalt_requests_running In-flight requests.\n"
                "# TYPE basalt_requests_running gauge\n"
                f"basalt_requests_running {STATE['slots_busy']}\n"
            )
            self._send_text(200, text)
        elif self.path == "/slots":
            payload = {"slots": [{"id": index, "is_processing": False} for index in range(ARGS.slots)]}
            self._send_json(200, payload)
        else:
            self._send_json(404, {"error": "not_found"})

    def _basalt_post(self):
        if self.path == "/v1/load":
            model = self._read_json().get("model", "")
            if not start_load(model):
                self._send_json(409, {"error": "busy"})
                return
            self._send_json(202, {"status": "loading", "model": model})
        elif self.path == "/v1/unload":
            model = self._read_json().get("model", "")
            stop_load(model)
            self._send_json(200, {"status": "unloaded", "model": model})
        else:
            self._send_json(404, {"error": "not_found"})

    # --- ollama ---

    def _ollama_get(self):
        if self.path == "/api/version":
            self._send_json(200, {"version": "0.0.0-fake"})
        elif self.path == "/api/tags":
            payload = {"models": [{"name": name, "size": 1024} for name in model_ids()]}
            self._send_json(200, payload)
        elif self.path == "/api/ps":
            loaded = loaded_names()
            payload = {"models": [{"name": name, "size_vram": 512} for name in model_ids() if name in loaded]}
            self._send_json(200, payload)
        else:
            self._send_json(404, {"error": "not_found"})

    def _ollama_post(self):
        if self.path == "/api/generate":
            body = self._read_json()
            model = body.get("model", "")
            keep_alive = body.get("keep_alive")
            if keep_alive == 0:
                stop_load(model)
            else:
                start_load(model)
            self._send_json(200, {"status": "success"})
        else:
            self._send_json(404, {"error": "not_found"})

    # --- llama.cpp ---

    def _llama_cpp_get(self):
        if self.path == "/health":
            self._loading_health(False)
        elif self.path == "/v1/models":
            if ARGS.router:
                loaded = loaded_names()
                payload = {"object": "list", "data": [{"id": name, "object": "model"} for name in model_ids() if name in loaded]}
                self._send_json(200, payload)
            else:
                self._openai_models(state_of=lambda name: True)
        elif self.path == "/models" and ARGS.router:
            payload = {"models": [{"model": name} for name in model_ids()]}
            self._send_json(200, payload)
        elif self.path == "/slots":
            with LOCK:
                busy = STATE["slots_busy"]
            payload = [
                {"id": index, "n_ctx": 4096, "is_processing": index < busy}
                for index in range(ARGS.slots)
            ]
            self._send_json(200, payload)
        else:
            self._send_json(404, {"error": "not_found"})

    def _llama_cpp_post(self):
        if self.path in ("/models/load", "/models/unload") and ARGS.router:
            model = self._read_json().get("model", "")
            if self.path == "/models/load":
                if not start_load(model):
                    self._send_json(409, {"error": "busy"})
                    return
                self._send_json(202, {"status": "loading", "model": model})
            else:
                stop_load(model)
                self._send_json(200, {"status": "unloaded", "model": model})
        else:
            self._send_json(404, {"error": "not_found"})

    # --- vllm ---

    def _vllm_get(self):
        if self.path == "/health":
            self._send_json(200, {"status": "ok"})
        elif self.path == "/health_generate":
            self._loading_health(False)
        elif self.path == "/v1/models":
            self._openai_models()
        elif self.path == "/metrics":
            with LOCK:
                busy = STATE["slots_busy"]
            text = (
                "# HELP vllm:kv_cache_usage_perc KV cache utilization ratio.\n"
                "# TYPE vllm:kv_cache_usage_perc gauge\n"
                f"vllm:kv_cache_usage_perc {kv_ratio()}\n"
                "# HELP vllm:num_requests_running Requests being processed.\n"
                "# TYPE vllm:num_requests_running gauge\n"
                f"vllm:num_requests_running {busy}\n"
                "# HELP vllm:num_requests_waiting Requests waiting.\n"
                "# TYPE vllm:num_requests_waiting gauge\n"
                f"vllm:num_requests_waiting {ARGS.waiting}\n"
            )
            self._send_text(200, text)
        else:
            self._send_json(404, {"error": "not_found"})

    # --- sglang ---

    def _sglang_get(self):
        if self.path == "/health":
            self._send_json(200, {"status": "ok"})
        elif self.path == "/health_generate":
            self._loading_health(False)
        elif self.path == "/v1/models":
            self._openai_models()
        elif self.path == "/metrics":
            text = (
                "# HELP sglang:token_usage Token usage ratio.\n"
                "# TYPE sglang:token_usage gauge\n"
                f"sglang:token_usage {kv_ratio()}\n"
            )
            self._send_text(200, text)
        else:
            self._send_json(404, {"error": "not_found"})

    # --- lmstudio ---

    def _lm_studio_get(self):
        if self.path == "/v1/models":
            self._openai_models()
        elif self.path == "/api/v1/models":
            loaded = loaded_names()
            payload = {
                "models": [{"identifier": name, "type": "llm"} for name in model_ids()],
                "loaded_instances": [
                    {"identifier": name, "config": {"context_length": 4096}} for name in model_ids() if name in loaded
                ],
            }
            self._send_json(200, payload)
        else:
            self._send_json(404, {"error": "not_found"})

    def _lm_studio_post(self):
        global INSTANCE_SEQ
        if self.path == "/api/v1/models/load":
            model = self._read_json().get("model", "")
            if not start_load(model):
                self._send_json(409, {"error": "busy"})
                return
            with LOCK:
                INSTANCE_SEQ += 1
                instance_id = f"inst-{INSTANCE_SEQ}"
                INSTANCES[instance_id] = model
            self._send_json(200, {"instance_id": instance_id, "status": "loaded", "load_time_seconds": ARGS.load_delay})
        elif self.path == "/api/v1/models/unload":
            body = self._read_json()
            instance_id = body.get("instance_id")
            if instance_id:
                model = INSTANCES.pop(instance_id, None)
                if model is None:
                    self._send_json(404, {"error": "unknown_instance"})
                    return
            else:
                model = body.get("model", "")
            stop_load(model)
            self._send_json(200, {"status": "unloaded", "model": model})
        else:
            self._send_json(404, {"error": "not_found"})

    # --- mlx ---

    def _mlx_get(self):
        if self.path == "/health":
            self._loading_health(False)
        elif self.path == "/v1/models":
            self._openai_models()
        else:
            self._send_json(404, {"error": "not_found"})

    # --- generic ---

    def _generic_get(self):
        if self.path == "/v1/models":
            payload = {"object": "list", "data": [{"id": name, "object": "model"} for name in model_ids()]}
            self._send_json(200, payload)
        else:
            self._send_json(404, {"error": "not_found"})

    # --- completions (all engines) ---

    def _completion(self):
        body = self._read_json()
        streaming = bool(body.get("stream"))
        with LOCK:
            STATE["requests"] += 1
            STATE["slots_busy"] += 1
        try:
            if streaming:
                self._stream_completion()
            else:
                time.sleep(0.05)
                payload = {
                    "id": "chatcmpl-fake",
                    "object": "chat.completion",
                    "model": body.get("model", "fake"),
                    "choices": [{"index": 0, "message": {"role": "assistant", "content": "fake response"}, "finish_reason": "stop"}],
                    "usage": {"prompt_tokens": 64, "completion_tokens": 128, "total_tokens": 192},
                }
                payload.update(completion_extras())
                self._send_json(200, payload)
        finally:
            with LOCK:
                STATE["slots_busy"] -= 1

    def _stream_completion(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        chunks = max(ARGS.stream_chunks, 1)
        try:
            for index in range(chunks):
                payload = {
                    "id": "chatcmpl-fake",
                    "object": "chat.completion.chunk",
                    "choices": [{"index": 0, "delta": {"content": f"chunk{index} "}, "finish_reason": None}],
                }
                if index == chunks - 1:
                    # The final chunk carries the stats the adapter accumulates (OpenAI-style).
                    payload["usage"] = {"prompt_tokens": 64, "completion_tokens": 128, "total_tokens": 192}
                    payload.update(completion_extras())
                self.wfile.write(f"data: {json.dumps(payload)}\n\n".encode())
                self.wfile.flush()
                time.sleep(ARGS.stream_delay)
            self.wfile.write(b"data: [DONE]\n\n")
            self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            # The adapter (or the client behind it) went away mid-stream: generation cancelled.
            with LOCK:
                STATE["cancelled"] += 1


def write_state_file():
    global ENGINES_STARTED
    if not ARGS.state:
        return
    previous = 0
    try:
        with open(ARGS.state, encoding="utf-8") as handle:
            previous = json.load(handle).get("engines_started", 0)
    except (OSError, ValueError):
        previous = 0
    ENGINES_STARTED = previous + 1
    payload = {
        "pid": os.getpid(),
        "port": PORT,
        "config": ARGS.config,
        "engine": ENGINE,
        "started": time.time(),
        "engines_started": ENGINES_STARTED,
    }
    with open(ARGS.state, "w", encoding="utf-8") as handle:
        json.dump(payload, handle)


def handle_sigterm(_signum, _frame):
    # The adapter's graceful shutdown SIGTERMs the engine; leave a marker so tests can see it.
    if ARGS and ARGS.state:
        try:
            with open(ARGS.state + ".terminated", "w", encoding="utf-8") as handle:
                handle.write("1")
        except OSError:
            pass
    sys.exit(0)


def resolve_port():
    if ARGS.port:
        return ARGS.port
    if ARGS.config and os.path.exists(ARGS.config):
        # basalt binds the port from its generated config.
        try:
            with open(ARGS.config, encoding="utf-8") as handle:
                port = json.load(handle).get("server", {}).get("port", 0)
            if port:
                return port
        except (OSError, ValueError):
            pass
    # Ollama reads its listen address from the environment.
    host = os.environ.get("OLLAMA_HOST", "")
    if host:
        tail = host.rsplit(":", 1)[-1]
        try:
            return int(tail)
        except ValueError:
            pass
    return 0


def main():
    global ARGS, PORT, ENGINE
    ARGS = parse_args()
    ENGINE = ARGS.engine
    signal.signal(signal.SIGTERM, handle_sigterm)
    server = ThreadingHTTPServer(("127.0.0.1", resolve_port()), Handler)
    PORT = server.server_address[1]
    write_state_file()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
