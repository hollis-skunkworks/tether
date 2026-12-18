#!/usr/bin/env python3
"""Exercise a throwaway Tether instance with fixture ACP adapters."""

from base64 import b64decode, b64encode
from contextlib import contextmanager
from http import client
import json
import os
from pathlib import Path
import socket
import subprocess
from tempfile import TemporaryDirectory
import time

REPO = Path(__file__).resolve().parents[1]


def run_smoke(root):
    tether = root / "tether"
    fake_acp = root / "fake-acp"
    subprocess.run(["go", "build", "-o", tether, "./cmd/tether"], cwd=REPO, check=True)
    subprocess.run(
        ["go", "test", "-c", "-o", fake_acp, "./internal/host"], cwd=REPO, check=True
    )
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    origin = f"http://127.0.0.1:{port}"
    adapters = ["claude", "codex"]
    for adapter in adapters:
        boot = root / "boot" / adapter
        boot.mkdir(parents=True)
        (boot / "launch.json").write_text(json.dumps({
            "schema": "seat-launch/0",
            "seat": adapter,
            "name": adapter,
            "shape": "continuity",
            "runtime": adapter,
            "acp": {"adapter": adapter, "protocol": 1},
            "env": {"SEATHOST_FAKE_ACP": "1"},
        }))
    terminal_boot = root / "boot" / "terminal"
    terminal_boot.mkdir()
    (terminal_boot / "launch.json").write_text(json.dumps({
        "schema": "seat-launch/0",
        "seat": "terminal",
        "shape": "continuity",
        "terminal": {"adapter": "terminal-fixture"},
    }))
    terminal_command = [
        "/bin/sh", "-c",
        "stty -echo; printf 'ready\\n'; "
        "while IFS= read -r input; do stty size; done",
    ]
    config = root / "tether.json"
    config.write_text(json.dumps({
        "tether": {
            "boot_root": str(root / "boot"),
            "root": str(root / "data"),
            "shim_dir": str(root / "shims"),
            "adapters": {
                **{a: [str(fake_acp), "-test.run=^$"] for a in adapters},
                "terminal-fixture": terminal_command,
            },
        },
        "database": {
            "sqlite": {"path": str(root / "identity.db")},
            "stores": {
                "chat": {
                    "driver": "sqlite",
                    "sqlite": {"path": str(root / "data" / "data" / "chat.db")},
                },
            },
        },
        "httphost": {"addr": f"127.0.0.1:{port}"},
        "identity": {
            "setup": "http",
            "bcrypt_cost": 4,
            "key_file": str(root / "identity.key"),
        },
        "auth": {"mode": "enforce"},
    }))

    def request(method, path, body=None, status=200, key=None, cookie=None):
        connection = client.HTTPConnection("127.0.0.1", port, timeout=5)
        headers = {
            "Content-Type": "application/json",
            "Origin": origin,
            "X-Requested-With": "XMLHttpRequest",
            "Accept": "application/json, text/event-stream",
        }
        if key:
            headers["Authorization"] = f"Bearer {key}"
        if cookie:
            headers["Cookie"] = cookie
        try:
            connection.request(
                method, path, json.dumps(body) if body is not None else None, headers
            )
            response = connection.getresponse()
            raw = response.read()
            assert response.status == status, (method, path, response.status, status)
            if response.getheader("Content-Type", "").startswith("text/event-stream"):
                raw = next(line[6:] for line in raw.splitlines() if line.startswith(b"data: "))
            return json.loads(raw) if raw else {}, response.getheader("Set-Cookie")
        finally:
            connection.close()

    env = {**os.environ, "SUBSTRATE_CONFIG": str(config)}
    env.pop("XDG_RUNTIME_DIR", None)  # Keep fixture shims in the throwaway process tree.

    @contextmanager
    def instance():
        with (root / "host.log").open("wb") as log:
            process = subprocess.Popen(
                [tether, "serve"], cwd=root, stdout=log, stderr=log,
                env=env,
            )
            try:
                for _ in range(120):
                    if process.poll() is not None:
                        raise RuntimeError((root / "host.log").read_text())
                    try:
                        request("GET", "/healthz")
                        break
                    except ConnectionRefusedError:
                        time.sleep(0.025)
                else:
                    raise RuntimeError("Tether failed to become ready")
                yield
            finally:
                if process.poll() is None:
                    process.terminate()
                try:
                    assert process.wait(timeout=15) == 0, "Tether shutdown failed"
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
                    raise

    def tool_call(name, arguments, key):
        response, _ = request("POST", "/mcp", {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": name, "arguments": arguments},
        }, key=key)
        return response

    def terminal_output(sid, offset, expected, key):
        seen = b""
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            page, _ = request("GET", f"/terminal/sessions/{sid}/events?offset={offset}", key=key)
            offset = page["next_offset"]
            seen += b"".join(b64decode(e["data"]) for e in page["events"])
            if expected in seen:
                return offset
            time.sleep(0.025)
        raise AssertionError(f"terminal output missing {expected!r}")

    sessions = {}
    terminal = None
    try:
        with instance():
            request("GET", "/seats", status=401)
            _, cookie = request("POST", "/api/setup", {
                "username": "fixture",
                "display_name": "Fixture",
                "password": "fixture-password-4321",
            })
            cookie = cookie.split(";")[0]
            request("GET", "/seats", cookie=cookie)
            keys = {}
            for name, scopes in {
                "session": ["tether.session", "tether.mcp"],
                "mcp": ["tether.mcp"],
            }.items():
                row, _ = request("POST", "/api/identity/keys", {
                    "name": name, "scopes": scopes,
                }, status=201, cookie=cookie)
                keys[name] = row["key"]
            operator = keys["session"]
            request("GET", "/seats", status=403, key=keys["mcp"])
            request("GET", "/seats", key=operator)
            for adapter in adapters:
                launched, _ = request("POST", f"/seats/{adapter}/sessions", key=operator)
                sid = launched["id"]
                sessions[sid] = None
                started, _ = request("POST", f"/sessions/{sid}/start", key=operator)
                sessions[sid] = started["pid"]
                args = {"session_id": sid}
                allowed = tool_call("tether_session_status", args, operator)
                denied = tool_call("tether_session_status", args, keys["mcp"])
                assert "result" in allowed and not allowed["result"].get("isError")
                assert denied.get("error") or denied.get("result", {}).get("isError")
            request("POST", "/terminal/seats/terminal/sessions", status=403, key=keys["mcp"])
            request("POST", "/seats/terminal/sessions", status=409, key=operator)
            terminal, _ = request("POST", "/terminal/seats/terminal/sessions", key=operator)
            term = f"/terminal/sessions/{terminal['id']}"
            offset = terminal_output(terminal["id"], 0, b"ready", operator)
            request("POST", f"{term}/resize", {"rows": 31, "cols": 91}, key=operator)

        with instance():
            live, _ = request("GET", term, key=operator)
            assert live["pid"] == terminal["pid"] and live["state"] == "running"
            resumed, _ = request("POST", "/terminal/seats/terminal/sessions", key=operator)
            assert resumed["id"] == terminal["id"]
            request("PUT", f"{term}/maintenance", {"hold": True}, key=operator)
            request("POST", "/terminal/seats/terminal/sessions", status=409, key=operator)
            request("POST", f"{term}/input", {"data": "Cg=="}, status=409, key=operator)
            request("GET", f"{term}/events?offset=0", key=operator)
            request("PUT", f"{term}/maintenance", {"hold": False}, key=operator)
            raw = b"size\n"
            written, _ = request("POST", f"{term}/input", {"data": b64encode(raw).decode()}, key=operator)
            assert written["bytes_written"] == len(raw)
            terminal_output(terminal["id"], offset, b"31 91", operator)
            request("PUT", f"{term}/maintenance", {"hold": True}, key=operator)
            request("POST", f"{term}/stop", key=operator)
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                state, _ = request("GET", term, key=operator)
                if state["state"] in ("stopped", "exited"):
                    terminal = None
                    break
                time.sleep(0.025)
            assert terminal is None, "terminal did not stop"
            request("POST", "/terminal/seats/terminal/sessions", status=409, key=operator)
            request("PUT", f"{term}/maintenance", {"hold": False}, key=operator)
            terminal, _ = request("POST", "/terminal/seats/terminal/sessions", key=operator)
            assert terminal["id"] != state["id"] and terminal["pid"] != live["pid"]
            terminal_output(state["id"], offset, b"31 91", operator)
            request("POST", f"/terminal/sessions/{terminal['id']}/stop", key=operator)
            terminal = None
            for sid, pid in list(sessions.items()):
                state, _ = request("GET", f"/sessions/{sid}", key=operator)
                assert state["state"] == "idle" and state["pid"] == pid
                for hold in [True, False]:
                    request("PUT", f"/sessions/{sid}/maintenance", {"hold": hold}, key=operator)
                request("POST", f"/sessions/{sid}/restart", key=operator)
                request("POST", f"/sessions/{sid}/stop", key=operator)
                del sessions[sid]
        print("PASS Substrate identity, HTTP and MCP scopes, two ACP fixtures, PTY resize/input/replay/maintenance, shim reattach, and lifecycle")
    finally:
        # Stop shims from failed assertions as well as those from successful smoke runs.
        if sessions or terminal is not None:
            with instance():
                if terminal is not None:
                    live, _ = request("GET", f"/terminal/sessions/{terminal['id']}", key=operator)
                    if live["state"] == "running":
                        request("POST", f"/terminal/sessions/{terminal['id']}/stop", key=operator)
                for sid in sessions:
                    request("POST", f"/sessions/{sid}/stop", key=operator)


if __name__ == "__main__":
    with TemporaryDirectory(prefix="tether-smoke-", dir="/tmp") as temp:
        run_smoke(Path(temp))
