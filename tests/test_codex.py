import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import unittest

from test_mcp import BINARY, Mcp, wait_for_process_exit


CODEX = Path(__file__).with_name("codex_fixture.py")


class CodexUpstream(unittest.TestCase):
    def setUp(self):
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.profile = directory / "profile.toml"
        self.ledger = directory / "ledger.jsonl"
        self.env = dict(os.environ, CODEX_FIXTURE_LEDGER=str(self.ledger), CODEX_FIXTURE_FAILURE="")

    def configure(self, server="fixture", *, lazy=False, writes=True):
        mode = "lazy_upstream = true\n" if lazy else ""
        write_allowlist = (
            'write_allowlist = ["fixture_write", "fixture_write_timeout", "fixture_write_with_prompt"]\n'
            if writes else ""
        )
        self.profile.write_text(
            f'{mode}allowlist = ["fixture_state", "fixture_change_catalog"]\n'
            f'{write_allowlist}'
            '[upstream]\ntransport = "codex_app_server"\n'
            f'server = {json.dumps(server)}\ncommand = {json.dumps(str(CODEX))}\n'
            'pass_env = ["CODEX_FIXTURE_LEDGER", "CODEX_FIXTURE_FAILURE"]\n'
            '[limits]\ncall_timeout_ms = 800\nscript_timeout_ms = 3500\n',
            encoding="utf-8",
        )
        return [str(BINARY), "--profile", str(self.profile)]

    def connect(self, **profile_options):
        mcp = Mcp(self.configure(**profile_options), env=self.env)
        self.addCleanup(mcp.close)
        mcp.start()
        return mcp

    def entries(self, event):
        if not self.ledger.exists():
            return []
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
        wait_for_process_exit(self.entries("process")[0]["pid"])

    def test_lazy_codex_write_can_be_first_and_owned_child_exits(self):
        mcp = self.connect(lazy=True)
        tools = mcp.request("tools/list", {})["tools"]
        self.assertEqual([t["name"] for t in tools], ["code_search", "code_read", "code_write"])
        self.assertEqual(tools[2]["annotations"], {
            "readOnlyHint": False, "destructiveHint": True, "idempotentHint": False,
        })
        self.assertEqual(self.entries("process"), [])

        self.assertTrue(mcp.value('return mcp.call("fixture_write", {value: 42}).ok;', "code_write"))
        self.assertEqual(mcp.value('return mcp.call("fixture_state", {}).result.structuredContent.value;'),
                         42)
        self.assertEqual(mcp.value("""
            return mcp.call("fixture_write", {value: 99}).error.code;
        """), "tool_denied")
        self.assertFalse(mcp.value('return mcp.call("fixture_write_with_prompt", {}).ok;', "code_write"))
        self.assertEqual(len(self.entries("prompt_denied")), 1)
        self.assertEqual([event["value"] for event in self.entries("write")], [42])
        self.assertEqual(len(self.entries("process")), 1)
        mcp.close()
        self.assertEqual(mcp.process.returncode, 0)
        self.assert_child_stopped()

    def test_lazy_codex_read_only_profile_can_search_first(self):
        mcp = self.connect(lazy=True, writes=False)
        self.assertEqual([t["name"] for t in mcp.request("tools/list", {})["tools"]],
                         ["code_search", "code_read"])
        write = mcp.request_id("tools/call", {"name": "code_write", "arguments": {
            "code": 'return mcp.call("fixture_write", {value: 42});',
        }})
        self.assertEqual(mcp.response(write)["error"]["code"], -32601)
        self.assertEqual(self.entries("process"), [])
        catalog = mcp.tool("code_search", {})["structuredContent"]
        self.assertEqual([t["name"] for t in catalog["tools"]],
                         ["fixture_change_catalog", "fixture_state"])
        self.assertEqual(len(self.entries("process")), 1)
        self.assertEqual(self.entries("write"), [])

    def test_lazy_codex_discovery_failure_can_recover(self):
        unavailable = self.ledger.with_suffix(".unavailable")
        unavailable.touch()
        mcp = self.connect(lazy=True)
        write = 'return mcp.call("fixture_write", {value: 42}).ok;'
        result = mcp.evaluate(write, "code_write")
        self.assertTrue(result["isError"], result)
        self.assertIn("Codex MCP tool discovery failed", result["content"][0]["text"])
        self.assertNotIn("private fixture diagnostic", result["content"][0]["text"])
        self.assertEqual(self.entries("call"), [])
        self.assert_child_stopped()
        unavailable.unlink()
        self.assertTrue(mcp.value(write, "code_write"))
        self.assertEqual(len(self.entries("process")), 2)
        self.assertEqual([event["value"] for event in self.entries("write")], [42])

    def test_lazy_codex_shutdown_during_initialization(self):
        self.ledger.with_suffix(".hold-initialize").touch()
        mcp = self.connect(lazy=True)
        mcp.request_id("tools/call", {"name": "code_write", "arguments": {
            "code": 'return mcp.call("fixture_write", {value: 42});',
        }})
        self.wait_for("initialize")
        # Allow the MCP service to drain pending requests before it cancels them.
        mcp.close(timeout=10)
        self.assertEqual(mcp.process.returncode, 0)
        self.assert_child_stopped()
        self.assertEqual(self.entries("call"), [])

    def test_lazy_codex_cancelled_initialization_can_recover(self):
        held = self.ledger.with_suffix(".hold-initialize")
        held.touch()
        mcp = self.connect(lazy=True)
        write = 'return mcp.call("fixture_write", {value: 42}).ok;'
        request_id = mcp.request_id("tools/call", {
            "name": "code_write", "arguments": {"code": write},
        })
        self.wait_for("initialize")
        mcp.notify("notifications/cancelled", {"requestId": request_id})
        self.assert_child_stopped()
        self.assertEqual(self.entries("call"), [])

        held.unlink()
        self.assertTrue(mcp.value(write, "code_write"))
        self.assertEqual(len(self.entries("process")), 2)
        self.assertEqual([event["value"] for event in self.entries("write")], [42])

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
