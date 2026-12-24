#!/usr/bin/env python3
"""Deterministic Codex App Server fixture with synthetic write effects."""

import json
import os
import sys
import time
from pathlib import Path

from fixture import tool, tool_result


def main():
    assert sys.argv[1:] == ["app-server", "--stdio", "--disable", "apps", "--disable", "plugins"]
    ledger = Path(os.environ["CODEX_FIXTURE_LEDGER"])
    state = None
    tools = {
        name: tool(name, hints)
        for name, hints in [
            ("fixture_state", {"readOnlyHint": True}),
            ("fixture_change_catalog", {"readOnlyHint": True}),
            ("fixture_write", {"readOnlyHint": False}),
            ("fixture_write_timeout", {"readOnlyHint": False}),
            ("fixture_write_with_prompt", {"readOnlyHint": False}),
        ]
    }

    def record(event, **fields):
        with ledger.open("a", encoding="utf-8") as file:
            print(json.dumps({"event": event, **fields}), file=file)

    def send(message):
        print(json.dumps(message), flush=True)

    record("process", pid=os.getpid())
    for line in sys.stdin:
        request = json.loads(line)
        method = request["method"]
        params = request.get("params", {})
        if method == "initialized":
            continue
        if method == "initialize":
            if ledger.with_suffix(".hold-initialize").exists():
                record("initialize")
                time.sleep(20)
            result = {}
        elif method == "config/read":
            result = {"config": {"mcp_servers": {
                "fixture": {"url": "https://fixture.example.invalid/mcp", "enabled": False},
                "other_http": {"url": "https://other.example.invalid/mcp"},
                "outer_bridge": {"command": "/must-not-start"},
            }}}
        elif method == "thread/start":
            assert params["ephemeral"] is True
            assert params["sandbox"] == "read-only"
            assert params["config"] == {
                "mcp_servers.fixture.enabled": True,
                "mcp_servers.other_http.enabled": False,
                "mcp_servers.outer_bridge.enabled": False,
            }
            record("thread", overrides=params["config"])
            result = {"thread": {"id": "fixture-thread"}}
        elif method == "mcpServerStatus/list":
            assert params["serverName"] == "fixture"
            assert params["threadId"] == "fixture-thread"
            assert params["detail"] == "toolsAndAuthOnly"
            result = {"data": [{
                "name": "fixture",
                "tools": tools,
                "serverCapabilities": {"tools": {"listChanged": True}},
            }]}
            if (os.environ.get("CODEX_FIXTURE_FAILURE") == "discovery"
                    or ledger.with_suffix(".unavailable").exists()):
                result["data"][0]["tools"] = {}
                result["data"][0]["toolsError"] = "private fixture diagnostic"
        elif method == "mcpServer/tool/call":
            assert params["server"] == "fixture"
            assert params["threadId"] == "fixture-thread"
            name = params["tool"]
            record("call", name=name)
            if name == "fixture_state":
                result = tool_result({"value": state})
            elif name == "fixture_change_catalog":
                tools["fixture_state"]["annotations"]["readOnlyHint"] = False
                result = tool_result({"changed": True})
            elif name == "fixture_write_with_prompt":
                send({"method": "mcpServer/elicitation/request", "id": "fixture-prompt", "params": {}})
                reply = json.loads(sys.stdin.readline())
                assert reply["id"] == "fixture-prompt"
                assert "error" in reply and "result" not in reply
                record("prompt_denied")
                result = {"isError": True, "content": [{"type": "text", "text": "Approval required"}]}
            else:
                assert name in {"fixture_write", "fixture_write_timeout"}
                state = params["arguments"]["value"]
                record("write", value=state)
                if name == "fixture_write_timeout":
                    time.sleep(20)
                result = tool_result({"value": state})
        else:
            raise AssertionError(f"Invalid fixture method: {method}")
        send({"id": request["id"], "result": result})


if __name__ == "__main__":
    main()
