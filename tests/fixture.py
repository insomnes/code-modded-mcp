"""Synthetic MCP fixture for the stdio and Streamable HTTP tests."""

import argparse
import json
import os
import sys
import threading
from contextlib import suppress
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


WAIT_TOOLS = {"fixture_wait", "fixture_write_timeout"}


class Fixture:
    def __init__(self, ledger=None):
        self.ledger = ledger
        self.lock = threading.Lock()
        self.pending = {}
        self.value = None

    def record(self, event, **fields):
        if self.ledger:
            with open(self.ledger, "a", encoding="utf-8") as file:
                print(json.dumps({"event": event, **fields}), file=file)

    def handle(self, message, deliver):
        method = message["method"]
        params = message.get("params", {})
        request_id = message.get("id")
        response = {"jsonrpc": "2.0", "id": request_id}
        if method == "notifications/cancelled":
            with self.lock:
                stopped = self.pending.get(params["requestId"])
                if stopped is not None:
                    self.record("cancelled", id=params["requestId"])
                    stopped.set()
            return
        if request_id is None:
            return

        if method == "initialize":
            result = {
                "protocolVersion": "2025-11-25",
                "capabilities": {"tools": {"listChanged": True}},
                "serverInfo": {"name": "synthetic-fixture", "version": "1"},
            }
        elif method == "tools/list":
            if not params.get("cursor"):
                result = {
                    "tools": [tool("fixture_echo", {"readOnlyHint": True}),
                              tool("fixture_write", {"readOnlyHint": False}),
                              tool("fixture_destructive", {"readOnlyHint": True, "destructiveHint": True})],
                    "nextCursor": "second",
                }
            else:
                result = {"tools": [tool(name) for name in (
                    "fixture_error", "fixture_wait", "fixture_large", "fixture_unlisted",
                    "fixture_changed", "fixture_state", "fixture_unmarked_write"
                )] + [tool("fixture_write_timeout", {"readOnlyHint": False})]}
        elif method == "tools/call":
            name = params["name"]
            args = params.get("arguments", {})
            extra = {"name": name, "id": request_id}
            if name in WAIT_TOOLS:
                stopped = threading.Event()
                with self.lock:
                    self.pending[request_id] = stopped
                    if name == "fixture_write_timeout":
                        self.value = args["value"]
                    self.record("call", **extra)
                stopped.wait(12)
                with self.lock:
                    self.pending.pop(request_id, None)
                result = tool_result({"stopped": stopped.is_set()})
            else:
                self.record("call", **extra)
                if name == "fixture_error":
                    result = {"isError": True, "content": [{"type": "text", "text": "fixture error"}]}
                elif name == "fixture_changed":
                    deliver({"jsonrpc": "2.0", "method": "notifications/tools/list_changed"})
                    result = tool_result({"changed": True})
                elif name in ("fixture_write", "fixture_unmarked_write", "fixture_destructive"):
                    with self.lock:
                        self.value = None if name == "fixture_destructive" else args["value"]
                        result = tool_result({"value": self.value})
                elif name == "fixture_state":
                    with self.lock:
                        result = tool_result({"value": self.value})
                elif name == "fixture_large":
                    result = tool_result({"text": "a" * (4 * 1024 * 1024)})
                else:
                    result = tool_result({"arguments": args})
        else:
            deliver({**response, "error": {"code": -32601, "message": "Method not found"}})
            return
        deliver({**response, "result": result})


def tool(name, annotations=None):
    result = {"name": name, "description": f"Synthetic tool {name}", "inputSchema": {"type": "object"}}
    if annotations:
        result["annotations"] = annotations
    return result


def tool_result(value):
    return {"content": [], "structuredContent": value}


def serve_stdio(fixture, hold_initialize=False):
    lock = threading.Lock()

    def deliver(response):
        with lock:
            print(json.dumps(response, separators=(",", ":")), flush=True)

    for line in sys.stdin:
        message = json.loads(line)
        if hold_initialize and message["method"] == "initialize":
            fixture.record("initialize", pid=os.getpid())
            threading.Event().wait(20)
        if (message["method"] == "tools/call"
                and message["params"]["name"] in WAIT_TOOLS):
            threading.Thread(target=fixture.handle, args=(message, deliver), daemon=True).start()
        else:
            fixture.handle(message, deliver)


def http_server(fixture, token=None):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_GET(self):
            self.send_error(405)

        def do_POST(self):
            if self.path != "/mcp":
                self.send_error(404)
                return
            if token and self.headers.get("Authorization") != f"Bearer {token}":
                self.send_error(401)
                return
            body = self.rfile.read(int(self.headers["Content-Length"]))
            message = json.loads(body)
            values = []
            fixture.handle(message, values.append)
            if not values:
                self.send_response(202)
                self.end_headers()
                return
            data = json.dumps(values[0], separators=(",", ":")).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            with suppress(BrokenPipeError, ConnectionResetError):
                self.wfile.write(data)

    return ThreadingHTTPServer(("127.0.0.1", 0), Handler)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--ledger")
    parser.add_argument("--hold-initialize", action="store_true")
    args = parser.parse_args()
    serve_stdio(Fixture(args.ledger), args.hold_initialize)
