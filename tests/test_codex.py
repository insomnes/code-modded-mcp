import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import unittest

from test_mcp import BINARY, Mcp


CODEX = Path(__file__).with_name("codex_fixture.py")


class CodexUpstream(unittest.TestCase):
    def setUp(self):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.profile = directory / "profile.toml"
        self.ledger = directory / "ledger.jsonl"
        self.env = dict(os.environ, CODEX_FIXTURE_LEDGER=str(self.ledger), CODEX_FIXTURE_FAILURE="")

    def configure(self, server="fixture"):
        self.profile.write_text(
            'allowlist = ["fixture_state", "fixture_change_catalog"]\n'
            'write_allowlist = ["fixture_write", "fixture_write_timeout", "fixture_write_with_prompt"]\n'
            '[upstream]\ntransport = "codex_app_server"\n'
            f'server = {json.dumps(server)}\ncommand = {json.dumps(str(CODEX))}\n'
            'pass_env = ["CODEX_FIXTURE_LEDGER", "CODEX_FIXTURE_FAILURE"]\n'
            '[limits]\ncall_timeout_ms = 800\nscript_timeout_ms = 3500\n',
            encoding="utf-8",
        )
        return [str(BINARY), "--profile", str(self.profile)]

    def connect(self):
        mcp = Mcp(self.configure(), env=self.env)
        self.addCleanup(mcp.close)
        mcp.start()
        return mcp

    def entries(self, event):
        return [row for row in map(json.loads, self.ledger.read_text().splitlines())
                if row["event"] == event]

    def wait_for(self, event):
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            entries = self.entries(event)
            if entries:
                return entries[0]
            time.sleep(0.01)
        self.fail(f"Missing fixture event {event}")

    def assert_child_stopped(self):
        pid = self.entries("process")[0]["pid"]
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                return
            time.sleep(0.01)
        self.fail("Owned App Server process survived cancellation")

    def test_codex_write_scope_and_isolation(self):
        mcp = self.connect()
        overrides = self.entries("thread")[0]["overrides"]
        self.assertTrue(overrides["mcp_servers.fixture.enabled"])
        self.assertFalse(overrides["mcp_servers.outer_bridge.enabled"])
        self.assertFalse(overrides["mcp_servers.other_http.enabled"])
        search = mcp.tool("code_search", {})["structuredContent"]["tools"]
        self.assertEqual([tool["name"] for tool in search], ["fixture_change_catalog", "fixture_state"])
        self.assertEqual(mcp.value('return mcp.call("fixture_write", {value: 42}).error.code;'), "tool_denied")
        self.assertEqual(mcp.value('return mcp.call("FIXTURE_WRITE", {value: 42}).error.code;', "code_write"), "tool_denied")
        self.assertEqual(self.entries("call"), [])

        self.assertEqual(mcp.value("""
            const write = mcp.call("fixture_write", {value: 42});
            return [write.ok, mcp.call("fixture_state", {}).result.structuredContent.value];
        """, "code_write"), [True, 42])
        self.assertFalse(mcp.value("""
            return mcp.call("fixture_write_with_prompt", {}).ok;
        """, "code_write"))
        self.assertEqual(len(self.entries("prompt_denied")), 1)
        self.assertEqual([event["value"] for event in self.entries("write")], [42])

    def test_codex_timeout_closes_session_after_write(self):
        mcp = self.connect()
        result = mcp.value("""
            const first = mcp.call("fixture_write_timeout", {value: 42});
            const second = mcp.call("fixture_write", {value: 99});
            return [first.error.code, second.error.code];
        """, "code_write")
        self.assertEqual(result, ["call_timeout", "tool_denied"])
        self.assert_child_stopped()
        self.assertEqual([event["value"] for event in self.entries("write")], [42])
        self.assertEqual([event["name"] for event in self.entries("call")], ["fixture_write_timeout"])
        self.assertTrue(mcp.evaluate("return 1;")["isError"])

    def test_codex_cancellation_closes_session_after_write(self):
        mcp = self.connect()
        request_id = mcp.request_id("tools/call", {"name": "code_write", "arguments": {
            "code": 'return mcp.call("fixture_write_timeout", {value: 42});',
        }})
        self.wait_for("write")
        mcp.notify("notifications/cancelled", {"requestId": request_id})
        self.assert_child_stopped()
        self.assertEqual([event["value"] for event in self.entries("write")], [42])

    def test_codex_catalog_change_blocks_dispatch(self):
        mcp = self.connect()
        self.assertEqual(mcp.value("""
            const changed = mcp.call("fixture_change_catalog", {});
            const stale = mcp.call("fixture_state", {});
            return [changed.ok, stale.error.code];
        """), [True, "upstream_error"])
        self.assertTrue(mcp.tool("code_search", {})["isError"])
        self.assertEqual([event["name"] for event in self.entries("call")], ["fixture_change_catalog"])

    def test_codex_rejects_a_stdio_registration(self):
        result = subprocess.run(self.configure(server="outer_bridge"), env=self.env,
                                capture_output=True, text=True, timeout=10)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("requires a registered HTTP MCP server", result.stderr)
        self.assertEqual(self.entries("thread"), [])

    def test_codex_rejects_a_failed_tool_catalog(self):
        self.env["CODEX_FIXTURE_FAILURE"] = "discovery"
        result = subprocess.run(self.configure(), env=self.env,
                                capture_output=True, text=True, timeout=10)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Codex MCP tool discovery failed", result.stderr)
        self.assertNotIn("private fixture diagnostic", result.stderr)
        self.assertEqual(self.entries("call"), [])
