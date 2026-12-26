#!/usr/bin/env python3
"""Fake basalt-subset engine for the adapter contract conformance harness.

Implements the slice of basalt's HTTP surface the adapter contract touches (health, model
listing, load/unload, Prometheus metrics, slots, OpenAI chat/completions with SSE streaming),
plus `/__harness/*` endpoints the tests drive directly. Stdlib only — no packaging impact,
runs under plain `cargo nextest`. This is a test double, never a product artifact.

Determinism knobs (all CLI):
  --models alpha,beta     model ids to list (merged with the generated config's models)
  --load-delay SECONDS    how long /v1/load takes before the model is loaded
  --stream-chunks N       SSE chunks per streaming completion
  --stream-delay SECONDS  pause between chunks (gives mid-stream aborts a window)
  --kv-used / --kv-capacity   canned Prometheus KV token values
  --slots N               /slots row count (drives requests_running)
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

ARGS = None
PORT = 0
LOCK = threading.Lock()
STATE = {
    "loaded": set(),
    "loading": None,  # {"model": str, "started": float, "delay": float}
    "cancelled": 0,
    "requests": 0,
    "slots_busy": 0,
}
ENGINES_STARTED = 0


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, help="generated basalt_config.json path")
    parser.add_argument("--port", type=int, default=0, help="listen port (0 = ephemeral)")
    parser.add_argument("--api-key", default=None, help="require this bearer token on engine APIs")
    parser.add_argument("--state", default=None, help="JSON state file written at boot")
    parser.add_argument("--models", default="", help="comma-separated model ids to list")
    parser.add_argument("--stream-chunks", type=int, default=5)
    parser.add_argument("--stream-delay", type=float, default=0.05)
    parser.add_argument("--load-delay", type=float, default=1.0)
    parser.add_argument("--kv-used", type=int, default=4096)
    parser.add_argument("--kv-capacity", type=int, default=8192)
    parser.add_argument("--slots", type=int, default=0, help="/slots row count")
    return parser.parse_args()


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


def loading_percent():
    with LOCK:
        loading = STATE["loading"]
        if not loading:
            return None
        elapsed = time.time() - loading["started"]
        delay = max(loading["delay"], 0.001)
        return min(99.0, elapsed / delay * 100.0)


def finish_load(model, delay):
    time.sleep(delay)
    with LOCK:
        if STATE["loading"] and STATE["loading"]["model"] == model:
            STATE["loading"] = None
            STATE["loaded"].add(model)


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

    # --- routes ---

    def do_GET(self):
        if self.path == "/health":
            percent = loading_percent()
            if percent is None:
                self._send_json(200, {"status": "ok"})
            else:
                self._send_json(503, {"status": "loading", "load": {"percent": percent}})
        elif self.path == "/__harness/state":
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
        elif self.path == "/__harness/config":
            try:
                with open(ARGS.config, encoding="utf-8") as handle:
                    config = json.load(handle)
                self._send_json(200, {"config": config})
            except (OSError, ValueError) as error:
                self._send_json(500, {"error": str(error)})
        elif not self._authorized():
            self._send_json(401, {"error": "unauthorized"})
        elif self.path == "/v1/models":
            with LOCK:
                loaded = set(STATE["loaded"])
            data = [{"id": name, "object": "model", "loaded": name in loaded} for name in model_ids()]
            self._send_json(200, {"object": "list", "data": data})
        elif self.path == "/metrics":
            with LOCK:
                used, capacity, busy = ARGS.kv_used, ARGS.kv_capacity, STATE["slots_busy"]
            body = (
                "# HELP basalt_kv_cache_used_tokens Tokens held by the KV cache.\n"
                "# TYPE basalt_kv_cache_used_tokens gauge\n"
                f"basalt_kv_cache_used_tokens {used}\n"
                "# HELP basalt_kv_cache_capacity_tokens KV cache capacity in tokens.\n"
                "# TYPE basalt_kv_cache_capacity_tokens gauge\n"
                f"basalt_kv_cache_capacity_tokens {capacity}\n"
                "# HELP basalt_requests_running In-flight requests.\n"
                "# TYPE basalt_requests_running gauge\n"
                f"basalt_requests_running {busy}\n"
            ).encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif self.path == "/slots":
            payload = {"slots": [{"id": index, "is_processing": False} for index in range(ARGS.slots)]}
            self._send_json(200, payload)
        else:
            self._send_json(404, {"error": "not_found"})

    def do_POST(self):
        if self.path == "/__harness/crash":
            # Immediate, unflushed death: the harness tests crash isolation with it.
            os._exit(1)
        if not self._authorized():
            self._send_json(401, {"error": "unauthorized"})
            return
        if self.path == "/v1/load":
            body = self._read_json()
            model = body.get("model", "")
            with LOCK:
                if model in STATE["loaded"] or (STATE["loading"] and STATE["loading"]["model"] == model):
                    self._send_json(409, {"error": "busy"})
                    return
                STATE["loading"] = {"model": model, "started": time.time(), "delay": ARGS.load_delay}
            threading.Thread(target=finish_load, args=(model, ARGS.load_delay), daemon=True).start()
            self._send_json(202, {"status": "loading", "model": model})
        elif self.path == "/v1/unload":
            body = self._read_json()
            model = body.get("model", "")
            with LOCK:
                STATE["loaded"].discard(model)
            self._send_json(200, {"status": "unloaded", "model": model})
        elif self.path in ("/v1/chat/completions", "/v1/completions"):
            self._completion()
        else:
            self._send_json(404, {"error": "not_found"})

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
                self._send_json(200, {
                    "id": "chatcmpl-fake",
                    "object": "chat.completion",
                    "model": body.get("model", "fake"),
                    "choices": [{"index": 0, "message": {"role": "assistant", "content": "fake response"}, "finish_reason": "stop"}],
                    "usage": {"prompt_tokens": 64, "completion_tokens": 128, "total_tokens": 192},
                    "timings": {"prompt_n": 64, "prompt_ms": 500, "predicted_n": 128, "decode_ms": 1000},
                })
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
                    payload["timings"] = {"prompt_n": 64, "prompt_ms": 500, "predicted_n": 128, "decode_ms": 1000}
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


def main():
    global ARGS, PORT
    ARGS = parse_args()
    signal.signal(signal.SIGTERM, handle_sigterm)
    port = ARGS.port
    if port == 0 and ARGS.config and os.path.exists(ARGS.config):
        # basalt binds the port from its generated config; --port overrides for the harness.
        try:
            with open(ARGS.config, encoding="utf-8") as handle:
                port = json.load(handle).get("server", {}).get("port", 0)
        except (OSError, ValueError):
            port = 0
    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    PORT = server.server_address[1]
    write_state_file()
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()