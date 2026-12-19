#!/usr/bin/env python3
"""Run scripts/launch_contract.py against a throwaway Tether v2 (loopback, fixture ACP adapter).

Starts Tether in enforce mode, issues three keys (two `tether.launch` principals and one
`tether.session` owner key), checks that the scopes keep the two surfaces apart, then runs the
contract. Nothing outside a temp directory and a loopback port is touched.
"""
from http import client
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from urllib.parse import quote

REPO = Path(__file__).resolve().parents[1]


def main(root):
    tether, fake = root / "tether", root / "fake-acp"
    subprocess.run(["go", "build", "-o", tether, "./cmd/tether"], cwd=REPO, check=True)
    subprocess.run(["go", "test", "-c", "-o", fake, "./internal/host"], cwd=REPO, check=True)
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    origin = f"http://127.0.0.1:{port}"
    boot = root / "boot" / "worker"
    boot.mkdir(parents=True)
    (boot / "launch.json").write_text(json.dumps({
        "schema": "seat-launch/0", "seat": "worker", "name": "worker", "shape": "concurrent", "max_sessions": 6,
        "runtime": "claude", "acp": {"adapter": "claude", "protocol": 1}, "env": {"SEATHOST_FAKE_ACP": "1"}}))
    catalog = root / "catalog.json"
    catalog.write_text(json.dumps({"revision": "r1", "templates": [{"id": "assistant", "name": "Assistant", "summary": "helps", "instructions": "PRIVATE-GUIDE", "skills": []}],
                                   "profiles": [{"id": "claude", "label": "Claude", "model": "sonnet"}], "skill_text": {}}))
    # A prepared worker mirror for GET /presence/v1/workspaces: profiles/worker-test/current -> mirror-x.
    profiles = root / "profiles"
    mirror = profiles / "worker-test" / "mirror-x"
    repo = mirror / "repos" / "one"
    repo.mkdir(parents=True)
    genv = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    gitc = ["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false", "-C", str(repo)]
    subprocess.run(gitc + ["init", "-q"], check=True, env=genv)
    (repo / "README.md").write_text("hello\n")
    subprocess.run(gitc + ["add", "README.md"], check=True, env=genv)
    subprocess.run(gitc + ["commit", "-q", "-m", "init"], check=True, env=genv)
    head = subprocess.run(gitc + ["rev-parse", "HEAD"], check=True, env=genv, capture_output=True, text=True).stdout.strip()
    # A remote URL carrying a credential: reported as a flag, never returned.
    subprocess.run(gitc + ["remote", "add", "origin", "https://x-access-token:CONTRACT-SECRET@example.invalid/owner/one.git"], check=True, env=genv)
    (mirror / "MIRROR.json").write_text(json.dumps({"schema": "worker-mirror/1", "profile": "worker-test", "refreshed_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                                                    "repos": [{"name": "owner/one", "path": "repos/one", "ref": "main", "commit": head, "clean": True}]}))
    (profiles / "worker-test" / "current").symlink_to("mirror-x")
    config = root / "tether.json"
    config.write_text(json.dumps({
        "tether": {"boot_root": str(root / "boot"), "root": str(root / "data"), "shim_dir": str(root / "shims"), "install_catalog": str(catalog),
                   "workspace_fact_roots": [str(profiles)],
                   "adapters": {"claude": [str(fake), "-test.run=^$"]}},
        "database": {"sqlite": {"path": str(root / "identity.db")},
                     "stores": {"chat": {"driver": "sqlite", "sqlite": {"path": str(root / "data" / "data" / "chat.db")}}}},
        "httphost": {"addr": f"127.0.0.1:{port}"},
        "identity": {"setup": "http", "bcrypt_cost": 4, "key_file": str(root / "identity.key")},
        "auth": {"mode": "enforce"}}))

    def request(method, path, body=None, status=200, key=None, cookie=None):
        c = client.HTTPConnection("127.0.0.1", port, timeout=10)
        h = {"Content-Type": "application/json", "Origin": origin, "X-Requested-With": "XMLHttpRequest", "Accept": "application/json"}
        if key:
            h["Authorization"] = f"Bearer {key}"
        if cookie:
            h["Cookie"] = cookie
        try:
            c.request(method, path, json.dumps(body) if body is not None else None, h)
            r = c.getresponse()
            raw = r.read()
            assert r.status == status, (method, path, r.status, status, raw[:200])
            return (json.loads(raw) if raw.strip() else {}), r.getheader("Set-Cookie")
        finally:
            c.close()

    env = {**os.environ, "SUBSTRATE_CONFIG": str(config)}
    env.pop("XDG_RUNTIME_DIR", None)
    with (root / "host.log").open("wb") as log:
        p = subprocess.Popen([tether, "serve"], cwd=root, stdout=log, stderr=log, env=env)
        try:
            for _ in range(200):
                if p.poll() is not None:
                    raise RuntimeError((root / "host.log").read_text())
                try:
                    request("GET", "/healthz")
                    break
                except (ConnectionRefusedError, AssertionError):
                    time.sleep(0.05)
            _, cookie = request("POST", "/api/setup", {"username": "fixture", "display_name": "Fixture", "password": "fixture-password-4321"})
            cookie = cookie.split(";")[0]
            keys = {}
            for name, scopes in {"launch_a": ["tether.launch"], "launch_b": ["tether.launch"], "owner": ["tether.session"], "presence": ["tether.presence"]}.items():
                row, _ = request("POST", "/api/identity/keys", {"name": name, "scopes": scopes}, status=201, cookie=cookie)
                keys[name] = row["key"]
                f = root / f"{name}.key"
                f.write_text(row["key"])
                f.chmod(0o600)
            # The two surfaces stay apart.
            request("GET", "/launch/v1/seats", key=keys["launch_a"])
            request("GET", "/launch/v1/seats", status=403, key=keys["owner"])
            request("GET", "/seats", status=403, key=keys["launch_a"])
            request("GET", "/launch/v1/seats", status=401)
            # Presence: read-only, its own scope, sees every launch's events.
            request("GET", "/presence/v1/sessions", key=keys["presence"])
            request("GET", "/presence/v1/sessions", status=403, key=keys["launch_a"])
            request("GET", "/presence/v1/sessions", status=403, key=keys["owner"])
            request("GET", "/launch/v1/seats", status=403, key=keys["presence"])
            request("GET", "/seats", status=403, key=keys["presence"])
            for method, path in (("POST", "/presence/v1/seats/worker/sessions"), ("POST", "/presence/v1/seats/worker/send"), ("DELETE", "/presence/v1/sessions/x")):
                c = client.HTTPConnection("127.0.0.1", port, timeout=10)
                c.request(method, path, "{}", {"Authorization": "Bearer " + keys["presence"], "Content-Type": "application/json", "Origin": origin, "X-Requested-With": "XMLHttpRequest"})
                code = c.getresponse().status
                c.close()
                assert code in (404, 405), (method, path, code)
            # Installations and profiles: readable with the presence key, not writable, nothing private in them.
            inst, _ = request("GET", "/presence/v1/installations", key=keys["presence"])
            profs, _ = request("GET", "/presence/v1/profiles", key=keys["presence"])
            assert inst["catalog_enabled"] is True and isinstance(inst["installations"], list), inst
            assert profs["revision"] == "r1" and [p["id"] for p in profs["profiles"]] == ["claude"] and profs["templates"][0]["id"] == "assistant", profs
            raw = json.dumps([inst, profs]) + json.dumps(request("GET", "/presence/v1/sessions", key=keys["presence"])[0])
            for banned in ("PRIVATE-GUIDE", "instructions", "skill_text", "mcp_token", "send_keys", "native_ref", "shim", "\"version\""):
                assert banned not in raw, banned
            for path in ("/presence/v1/installations", "/presence/v1/profiles"):
                request("GET", path, status=403, key=keys["launch_a"])
                request("GET", path, status=403, key=keys["owner"])
                c = client.HTTPConnection("127.0.0.1", port, timeout=10)
                c.request("POST", path, '{"revision":"r1","workspace":"evil","profile":"claude","definition":"assistant","name":"X"}', {"Authorization": "Bearer " + keys["presence"], "Content-Type": "application/json", "Origin": origin, "X-Requested-With": "XMLHttpRequest"})
                code = c.getresponse().status
                c.close()
                assert code in (404, 405), (path, code)
            print("PASS presence key reads installations and profiles (nothing private, no write)", flush=True)
            # Workspace facts: the presence key reads a source inside the fact roots; other keys are refused.
            ws = "/presence/v1/workspaces?source=" + quote(str(profiles / "worker-test" / "current"))
            facts, _ = request("GET", ws, key=keys["presence"])
            assert facts["mirror"]["present"] is True and facts["mirror"]["profile"] == "worker-test", facts
            assert facts["complete"] is True, facts
            assert [(r["name"], r["head"], r["matches_manifest"], r["dirty"], r["remote_url_has_userinfo"], r["hooks"], r["alternates"]) for r in facts["repos"]] == \
                [("owner/one", head, True, 0, True, 0, False)], facts
            for banned in ("hello", "CONTRACT-SECRET", "example.invalid", "x-access-token"):
                assert banned not in json.dumps(facts), (banned, facts)
            request("GET", ws, status=403, key=keys["launch_a"])
            request("GET", ws, status=403, key=keys["owner"])
            request("GET", ws, status=401)
            outside, _ = request("GET", "/presence/v1/workspaces?source=" + quote(str(root)), status=403, key=keys["presence"])
            assert outside["code"] == "outside_fact_roots", outside
            c = client.HTTPConnection("127.0.0.1", port, timeout=10)
            c.request("POST", ws, "{}", {"Authorization": "Bearer " + keys["presence"], "Content-Type": "application/json", "Origin": origin, "X-Requested-With": "XMLHttpRequest"})
            code = c.getresponse().status
            c.close()
            assert code in (404, 405), ("POST workspaces", code)
            print("PASS presence key reads workspace facts inside the fact roots (other keys refused, outside refused, no write)", flush=True)
            print("PASS scopes: tether.launch reaches only /launch/v1; tether.session does not reach it; tether.presence reads /presence/v1 and changes nothing", flush=True)
            # CONTRACT_REPEAT=N runs the contract N times against this one instance (flake hunting).
            runs, rc = int(os.environ.get("CONTRACT_REPEAT", "1")), 0
            for i in range(runs):
                r = subprocess.run([sys.executable, "-I", str(REPO / "scripts" / "launch_contract.py"), "--url", origin + "/launch/v1",
                                    "--token-file", str(root / "launch_a.key"), "--other-token-file", str(root / "launch_b.key"),
                                    "--seat", "worker", "--busy-text", "long", "--mode", "tether"],
                                   capture_output=runs > 1, text=True)
                if runs > 1 and r.returncode != 0:
                    print(f"run {i + 1}/{runs} FAILED:\n{r.stdout}", flush=True)
                rc = rc or r.returncode
            if runs > 1:
                print(f"{runs} contract runs, {'all passed' if rc == 0 else 'FAILURES'}", flush=True)
            # The presence key sees the events of launches it did not make; a second launch key does not.
            seen, _ = request("GET", "/presence/v1/events?after=0&limit=500", key=keys["presence"])
            kinds = {e["kind"] for e in seen["events"]}
            assert {"session.opened", "session.started", "session.exited", "session.closed"} <= kinds, kinds
            others, _ = request("GET", "/launch/v1/events?after=0", key=keys["launch_b"])
            assert not [e for e in others["events"] if e["kind"] == "session.closed"], "launch_b saw launch_a's events"
            print("PASS presence key reads every launch's lifecycle events; another launch key does not", flush=True)
            return rc
        finally:
            p.terminate()
            try:
                p.wait(timeout=15)
            except subprocess.TimeoutExpired:
                p.kill()
            subprocess.run(["pkill", "-f", str(root / "fake-acp")], check=False)


if __name__ == "__main__":
    with TemporaryDirectory(prefix="tether-launch-", dir="/tmp") as temp:
        sys.exit(main(Path(temp)))
