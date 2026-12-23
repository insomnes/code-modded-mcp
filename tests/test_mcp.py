import json
import os
from pathlib import Path
import queue
import subprocess
import sys
import tempfile
import threading
import time
import unittest

from fixture import Fixture, http_server

ROOT = Path(__file__).resolve().parents[1]
BINARY = Path(os.environ.get("ADAPTER_BIN", ROOT / "target/debug/code-modded-mcp"))
FIXTURE = Path(__file__).with_name("fixture.py")


class Mcp:
    def __init__(self, command, env=None):
        self.process = subprocess.Popen(
            command, text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, env=env,
        )
        self.responses = queue.Queue()
        self.next_id = 0
        self.reader = threading.Thread(target=self.read, daemon=True)
        self.reader.start()

    def read(self):
        for line in self.process.stdout:
            self.responses.put(json.loads(line))
        self.responses.put(None)

    def close(self):
        self.process.stdin.close()
        try:
            self.process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=5)
            raise
        finally:
            self.reader.join(timeout=5)
            self.process.stdout.close()
            self.process.stderr.close()

    def notify(self, method, params):
        self.send({"jsonrpc": "2.0", "method": method, "params": params})

    def send(self, message):
        self.process.stdin.write(json.dumps(message) + "\n")
        self.process.stdin.flush()

    def request_id(self, method, params):
        self.next_id += 1
        self.send({"jsonrpc": "2.0", "id": self.next_id, "method": method, "params": params})
        return self.next_id

    def response(self, request_id, timeout=8):
        deadline = time.monotonic() + timeout
        while True:
            message = self.responses.get(timeout=max(0, deadline - time.monotonic()))
            if message is None:
                raise AssertionError(f"Adapter exited: {self.process.stderr.read()}")
            if message.get("id") == request_id:
                return message

    def request(self, method, params):
        reply = self.response(self.request_id(method, params))
        if "error" in reply:
            raise AssertionError(reply["error"])
        return reply["result"]

    def start(self):
        result = self.request("initialize", {
            "protocolVersion": "2025-11-25", "capabilities": {},
            "clientInfo": {"name": "adapter-tests", "version": "1"},
        })
        self.notify("notifications/initialized", {})
        return result

    def tool(self, name, arguments):
        return self.request("tools/call", {"name": name, "arguments": arguments})

    def evaluate(self, script):
        return self.tool("code_read", {"code": script})

    def value(self, script):
        result = self.evaluate(script)
        if result.get("isError"):
            raise AssertionError(result)
        return result["structuredContent"]["value"]


class PublicBoundary(unittest.TestCase):
    def configure(self, transport, call_ms=1500, script_ms=3500, extra_names=()):
        work = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.ledger = work / "requests.jsonl"
        env = dict(os.environ, FIXTURE_BEARER="synthetic-test-token")
        if transport == "stdio":
            options = f'transport = "stdio"\ncommand = {json.dumps(sys.executable)}\n'
            options += f"args = {json.dumps([str(FIXTURE), '--ledger', str(self.ledger)])}\n"
        else:
            server = http_server(Fixture(self.ledger), env["FIXTURE_BEARER"])
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            self.addCleanup(server.server_close)
            self.addCleanup(server.shutdown)
            options = 'transport = "streamable_http"\nbearer_token_env = "FIXTURE_BEARER"\n'
            options += f'url = "http://127.0.0.1:{server.server_port}/mcp"\n'
        names = ["fixture_echo", "fixture_error", "fixture_wait", "fixture_large",
                 "fixture_write", "fixture_destructive", "fixture_missing", *extra_names]
        profile = work / "profile.toml"
        profile.write_text(
            f"allowlist = {json.dumps(names)}\n[upstream]\n{options}"
            f"[limits]\ncall_timeout_ms = {call_ms}\nscript_timeout_ms = {script_ms}\n",
            encoding="utf-8",
        )
        self.adapter = Mcp([str(BINARY), "--profile", str(profile)], env)
        self.addCleanup(self.adapter.close)
        self.adapter.start()

    def entries(self):
        if not self.ledger.exists():
            return []
        return [json.loads(line) for line in self.ledger.read_text().splitlines()]

    def wait_for_entry(self, predicate):
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            for entry in self.entries():
                if predicate(entry):
                    return entry
            time.sleep(0.01)
        self.fail(f"Expected upstream event, observed {self.entries()}")

    def check_transport(self, transport):
        self.configure(transport)
        mcp = self.adapter
        names = [tool["name"] for tool in mcp.request("tools/list", {})["tools"]]
        self.assertEqual(names, ["code_search", "code_read"])
        search = mcp.tool("code_search", {"query": "FIXTURE", "limit": 2})["structuredContent"]
        self.assertEqual(search["total"], 4)
        self.assertEqual(search["nextOffset"], 2)
        self.assertEqual([t["name"] for t in search["tools"]], ["fixture_echo", "fixture_error"])
        second = mcp.tool("code_search", {"offset": 2})["structuredContent"]
        self.assertEqual([t["name"] for t in second["tools"]], ["fixture_large", "fixture_wait"])
        self.assertIsNone(second["nextOffset"])

        denied = ["fixture_write", "fixture_destructive", "fixture_missing",
                  "fixture_unlisted", "FIXTURE_ECHO"]
        self.assertEqual(
            mcp.value(f"return {json.dumps(denied)}.map(name => mcp.call(name, {{}}).error.code);"),
            ["tool_denied"] * len(denied),
        )
        self.assertEqual(self.entries(), [])

        self.assertEqual(mcp.value('return mcp.call("fixture_echo", {number: 7, text: "λ"}).result.structuredContent;'),
                         {"arguments": {"number": 7, "text": "λ"}})
        self.assertEqual(mcp.value("""
            const good = mcp.call("fixture_echo", {n: 3});
            const bad = mcp.call("fixture_error", {});
            const final = mcp.call("fixture_echo", {n: 4});
            return [good.result.structuredContent.arguments.n, bad.ok,
                    bad.result.content[0].text, final.result.structuredContent.arguments.n];
        """), [3, False, "fixture error", 4])
        self.assertEqual(mcp.value('return mcp.call("fixture_large", {}).error.code;'), "reply_limit")
        self.assertEqual([e["name"] for e in self.entries()],
                         ["fixture_echo", "fixture_echo", "fixture_error", "fixture_echo", "fixture_large"])

        ids_before = len(self.entries())
        self.assertEqual(mcp.value("""
            return Array.from({length: 9}, () => {
                const r = mcp.call("fixture_echo", {});
                return r.ok ? "ok" : r.error.code;
            });
        """), ["ok"] * 8 + ["call_limit"])
        self.assertEqual(len(self.entries()) - ids_before, 8)

        self.assertEqual(mcp.value('globalThis.marker = 42; return globalThis.marker;'), 42)
        self.assertEqual(mcp.value('return typeof globalThis.marker;'), "undefined")

        request_id = mcp.request_id("tools/call", {"name": "code_read", "arguments": {
            "code": 'mcp.call("fixture_wait", {}); return mcp.call("fixture_echo", {});',
        }})
        first_wait = self.wait_for_entry(lambda e: e.get("name") == "fixture_wait")
        mcp.notify("notifications/cancelled", {"requestId": request_id})
        self.wait_for_entry(lambda e: e["event"] == "cancelled" and e["id"] == first_wait["id"])
        self.assertEqual(mcp.value("return 5;"), 5)

        self.assertEqual(mcp.value('return mcp.call("fixture_wait", {}).error.code;'), "call_timeout")
        self.wait_for_entry(lambda e: e["event"] == "cancelled" and e["id"] != first_wait["id"])
        self.assertEqual(len([e for e in self.entries() if e.get("name") == "fixture_echo"]), 11)

    def test_stdio_public_boundary(self):
        self.check_transport("stdio")

    def test_streamable_http_public_boundary(self):
        self.check_transport("streamable_http")

    def test_guest_limits(self):
        self.configure("stdio", script_ms=6500)
        mcp = self.adapter
        self.assertEqual(mcp.value('return "x".repeat(65534);'), "x" * 65534)
        errors = [
            ('return "x".repeat(65535);', "Script result exceeds 64 KiB"),
            ('return 0;' + " " * 65536, "Script exceeds 64 KiB"),
            ('return Promise.resolve(1);', "did not return a synchronous JSON value"),
        ]
        for script, message in errors:
            with self.subTest(message=message):
                result = mcp.evaluate(script)
                self.assertTrue(result["isError"], result)
                self.assertIn(message, result["content"][0]["text"])
        result = mcp.evaluate('return "x".repeat(64 * 1024 * 1024).length;')
        self.assertTrue(result["isError"], result)
        self.assertEqual(mcp.value("return typeof std + ':' + typeof os;"), "undefined:undefined")
        self.assertEqual(self.entries(), [])

    def test_script_deadline(self):
        self.configure("stdio", call_ms=1000, script_ms=1500)
        result = self.adapter.evaluate("while (true) {}")
        self.assertTrue(result["isError"], result)
        self.assertIn("Script deadline exceeded", result["content"][0]["text"])
        self.assertEqual(self.adapter.value("return 42;"), 42)
        self.assertEqual(self.entries(), [])

    def test_catalog_change_disables_dispatch(self):
        self.configure("stdio", extra_names=["fixture_changed"])
        result = self.adapter.evaluate('return mcp.call("fixture_changed", {});')
        self.assertFalse(result.get("isError"), result)
        cutoff = time.monotonic() + 3
        while time.monotonic() < cutoff:
            search = self.adapter.tool("code_search", {})
            if search.get("isError"):
                break
            time.sleep(0.01)
        self.assertTrue(search.get("isError"), search)
        denied = self.adapter.evaluate('return mcp.call("fixture_echo", {});')
        self.assertTrue(denied.get("isError"), denied)
        self.assertEqual([e["name"] for e in self.entries()], ["fixture_changed"])
