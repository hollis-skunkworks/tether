#!/usr/bin/env python3
"""Exercise a throwaway Tether instance with fixture ACP adapters."""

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
    config = root / "tether.json"
    config.write_text(json.dumps({
        "tether": {
            "boot_root": str(root / "boot"),
            "root": str(root / "data"),
            "shim_dir": str(root / "shims"),
            "adapters": {a: [str(fake_acp), "-test.run=^$"] for a in adapters},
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

    sessions = {}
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

        with instance():
            for sid, pid in list(sessions.items()):
                state, _ = request("GET", f"/sessions/{sid}", key=operator)
                assert state["state"] == "idle" and state["pid"] == pid
                for hold in [True, False]:
                    request("PUT", f"/sessions/{sid}/maintenance", {"hold": hold}, key=operator)
                request("POST", f"/sessions/{sid}/restart", key=operator)
                request("POST", f"/sessions/{sid}/stop", key=operator)
                del sessions[sid]
        print("PASS Substrate identity, HTTP and MCP scopes, two ACP fixtures, shim reattach, and lifecycle")
    finally:
        # Stop shims from failed assertions as well as those from successful smoke runs.
        if sessions:
            with instance():
                for sid in sessions:
                    request("POST", f"/sessions/{sid}/stop", key=operator)


if __name__ == "__main__":
    with TemporaryDirectory(prefix="tether-smoke-", dir="/tmp") as temp:
        run_smoke(Path(temp))
