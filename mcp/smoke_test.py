"""Smoke test for the MongoDB MCP server the demo uses (step 11, D-046), run without Claude.

Starts the server exactly as Claude Desktop does (claude_desktop_config.example.json: read-only flag, the
read-only Atlas user, connect and Atlas admin tools disabled, telemetry off), speaks MCP to it over stdio,
and checks:
  1. the server starts and lists its tools;
  2. no tool that writes is offered (insert, update, delete, drop, create, rename), and no connect tool;
  3. the aggregate tool runs the ask-it-twice pipeline (atlas/mql/ask_it_twice.json) and returns the checked
     numbers (outputs/ask_it_twice_3ways.csv): Uber + Lyft 79,357,235 -> 75,831,648.
The connection string is read from .env (MONGODB_URI_READONLY) and passed in the environment only; nothing
here prints it.

Run from repo/:  .venv/bin/python mcp/smoke_test.py
"""
import json
import os
import re
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "atlas"))
from common import env_get, mql_file  # noqa: E402

SERVER = "mongodb-mcp-server@3.5.0"
DISABLED = "connect,disconnect,export,atlas,atlas-local,assistant"
WRITE_WORDS = ("insert", "update", "delete", "drop", "create", "rename")
EXPECTED = {"uber + lyft": (79357235, 75831648), "yellow": (29073054, 32922288)}


class Server:
    def __init__(self):
        env = dict(os.environ,
                   MDB_MCP_CONNECTION_STRING=env_get("MONGODB_URI_READONLY"),
                   MDB_MCP_READ_ONLY="true", MDB_MCP_DISABLED_TOOLS=DISABLED,
                   MDB_MCP_TELEMETRY="disabled", DO_NOT_TRACK="1")
        self.p = subprocess.Popen(["npx", "-y", SERVER, "--readOnly"], env=env, text=True,
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        del env
        self.next_id = 0

    def send(self, method, params=None, notify=False):
        msg = {"jsonrpc": "2.0", "method": method, "params": params or {}}
        if not notify:
            self.next_id += 1
            msg["id"] = self.next_id
        self.p.stdin.write(json.dumps(msg) + "\n")
        self.p.stdin.flush()
        if notify:
            return None
        while True:  # skip notifications and log messages until our response arrives
            line = self.p.stdout.readline()
            if not line:
                raise RuntimeError("the MCP server closed its output")
            reply = json.loads(line)
            if reply.get("id") == self.next_id:
                if "error" in reply:
                    raise RuntimeError(f"{method}: {reply['error'].get('message')}")
                return reply["result"]

    def close(self):
        self.p.stdin.close()
        self.p.terminate()
        self.p.wait(timeout=10)


def main():
    problems = []

    def check(name, ok, detail=""):
        print(f"{'PASS' if ok else 'FAIL'}  {name}" + (f"  [{detail}]" if detail else ""), flush=True)
        if not ok:
            problems.append(name)

    s = Server()
    try:
        info = s.send("initialize", {"protocolVersion": "2025-06-18", "capabilities": {},
                                     "clientInfo": {"name": "who-switched-smoke-test", "version": "1.0"}})
        s.send("notifications/initialized", notify=True)
        server = info.get("serverInfo", {})
        check("server starts and answers initialize", bool(server), f"{server.get('name')} {server.get('version')}")

        tools = {t["name"]: t for t in s.send("tools/list")["tools"]}
        print("tools offered:", ", ".join(sorted(tools)))
        writers = [n for n in tools if any(w in n for w in WRITE_WORDS)]
        check("no tool that writes is offered (read-only)", not writers, ", ".join(writers) or "none")
        check("no connect tool (the connection is fixed in the config)", "connect" not in tools)
        check("the tools the demo needs are there", {"aggregate", "find", "count", "list-collections"} <= set(tools))

        args = {"database": "who_switched", "collection": "zone_month", "pipeline": mql_file("ask_it_twice.json")}
        props = tools["aggregate"].get("inputSchema", {}).get("properties", {})
        if "connectionId" in props:
            args["connectionId"] = "preconfigured"
        result = s.send("tools/call", {"name": "aggregate", "arguments": args})
        text = " ".join(c.get("text", "") for c in result.get("content", []) if c.get("type") == "text")
        numbers = {int(n) for n in re.findall(r"\b\d{7,9}\b", text)}
        found = all(a in numbers and b in numbers for a, b in EXPECTED.values())
        check("aggregate over MCP returns the checked ask-it-twice numbers", found and not result.get("isError"),
              "Uber + Lyft 79,357,235 -> 75,831,648; yellow 29,073,054 -> 32,922,288")
    finally:
        s.close()

    if problems:
        print("\nCHECKS FAILED: " + "; ".join(problems))
        sys.exit(1)
    print("\nALL CHECKS PASSED")


if __name__ == "__main__":
    main()
