#!/usr/bin/env python3
"""Prove the rollback rule for launch isolation and lifecycle bindings: restore the config with the binary.

Builds the previous release (default 0ba77a1, the base before CW-20261227-0001/0003) and this tree, then on a
throwaway enforce-mode host (temp root, loopback port, synthetic keys, fixture ACP agent):

  1. the previous binary starts on the pre-upgrade config;
  2. this binary starts on the upgraded config (tether.launch_grants + lifecycle_bindings) and launches a session,
     so the data dir now holds records written by the new build (principal field, per-principal ledger);
  3. the previous binary REFUSES to start on the upgraded config: tether.launch_grants is decoded strictly
     (cmd/tether/main.go readSettings, DisallowUnknownFields);
  4. the previous binary with only lifecycle_bindings added (top-level key, not decoded by older builds) is
     reported: it starts and silently ignores the block, so every hook applies to every session again;
  5. the previous binary starts on the restored pre-upgrade config against the same data dir, and the launch
     key still reads the session the new build launched (no data migration either way).

Usage: scripts/rollback_config_proof.py [--old-ref 0ba77a1]. Exits 1 on any failure. Nothing outside a temp
directory and a loopback port is touched.
"""
import argparse
from http import client
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
from tempfile import TemporaryDirectory
import time

REPO = Path(__file__).resolve().parents[1]
RESERVED_PORTS = {18793}  # the home-laptop pilot; never used as a fixture port


def free_port():
    while True:
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        if port not in RESERVED_PORTS:
            return port


def revision():
    """The commit this run is on and whether the tree differs from it, for the report header."""
    def git(*a):
        r = subprocess.run(["git", "-C", str(REPO), *a], capture_output=True, text=True)
        return r.stdout.strip() if r.returncode == 0 else None
    sha = git("rev-parse", "HEAD")
    if not sha:
        return "revision: unknown (not a git checkout)"
    dirty = git("status", "--porcelain")
    return f"revision: {sha} tree: {'DIRTY' if dirty else 'clean'}"


def build(root, old_ref):
    new, old, fake = root / "tether-new", root / "tether-old", root / "fake-acp"
    subprocess.run(["go", "build", "-o", new, "./cmd/tether"], cwd=REPO, check=True)
    subprocess.run(["go", "test", "-c", "-o", fake, "./internal/host"], cwd=REPO, check=True)
    src = root / "old-src"
    src.mkdir()
    archive = subprocess.run(["git", "-C", str(REPO), "archive", old_ref], check=True, capture_output=True).stdout
    subprocess.run(["tar", "-x", "-C", str(src)], input=archive, check=True)
    subprocess.run(["go", "build", "-o", old, "./cmd/tether"], cwd=src, check=True)
    return new, old, fake


def main(root, old_ref):
    old_sha = subprocess.run(["git", "-C", str(REPO), "rev-parse", old_ref], capture_output=True, text=True).stdout.strip() or "unresolved"
    print(f"rollback_config_proof {revision()}; old ref {old_ref} = {old_sha}", flush=True)
    new, old, fake = build(root, old_ref)
    port = free_port()
    origin = f"http://127.0.0.1:{port}"
    boot = root / "boot" / "worker"
    boot.mkdir(parents=True)
    (boot / "launch.json").write_text(json.dumps({
        "schema": "seat-launch/0", "seat": "worker", "name": "worker", "shape": "concurrent", "max_sessions": 4,
        "runtime": "claude", "acp": {"adapter": "claude", "protocol": 1}, "env": {"SEATHOST_FAKE_ACP": "1"}}))
    pre = {
        "tether": {"boot_root": str(root / "boot"), "root": str(root / "data"), "shim_dir": str(root / "shims"),
                   "adapters": {"claude": [str(fake), "-test.run=^$"]}},
        "database": {"sqlite": {"path": str(root / "identity.db")},
                     "stores": {"chat": {"driver": "sqlite", "sqlite": {"path": str(root / "data" / "data" / "chat.db")}}}},
        "httphost": {"addr": f"127.0.0.1:{port}"},
        "identity": {"setup": "http", "bcrypt_cost": 4, "key_file": str(root / "identity.key")},
        "auth": {"mode": "enforce"}}
    config = root / "tether.json"
    backup = root / "tether.json.pre-upgrade"
    env = {**os.environ, "SUBSTRATE_CONFIG": str(config)}
    env.pop("XDG_RUNTIME_DIR", None)
    results = []

    def check(name, ok, detail=""):
        results.append((name, ok, detail))
        print(f"{'PASS' if ok else 'FAIL'} {name}" + (f"  [{detail}]" if detail else ""), flush=True)

    def request(method, path, body=None, key=None, cookie=None):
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
            return r.status, (json.loads(raw) if raw.strip() else {}), r.getheader("Set-Cookie")
        finally:
            c.close()

    class Host:
        def __init__(self, binary, label):
            self.binary, self.label, self.log = binary, label, root / f"{label}.log"

        def __enter__(self):
            out = subprocess.run(["lsof", "-nP", f"-iTCP:{port}", "-sTCP:LISTEN"], capture_output=True, text=True).stdout \
                if shutil.which("lsof") else ""
            assert not out.strip(), f"port {port} already in use:\n{out}"
            self.f = self.log.open("wb")
            self.p = subprocess.Popen([self.binary, "serve"], cwd=root, stdout=self.f, stderr=self.f, env=env)
            for _ in range(300):
                if self.p.poll() is not None:
                    return self
                try:
                    if request("GET", "/healthz")[0] == 200:
                        return self
                except ConnectionRefusedError:
                    pass
                time.sleep(0.05)
            raise RuntimeError(f"{self.label} never became healthy")

        def __exit__(self, *_):
            if self.p.poll() is None:
                self.p.terminate()
                try:
                    self.p.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    self.p.kill()
            self.f.close()

    def refuses(binary, label, needle):
        r = subprocess.run([binary, "serve"], cwd=root, env=env, capture_output=True, text=True, timeout=60)
        text = r.stdout + r.stderr
        (root / f"{label}.log").write_text(text)
        line = next((l for l in text.splitlines() if needle in l), text.strip().splitlines()[-1] if text.strip() else "")
        return r.returncode != 0 and needle in text, f"exit={r.returncode} {line.strip()[:220]}"

    # 1. Previous binary on the pre-upgrade config; set up the owner and two launch keys.
    config.write_text(json.dumps(pre, indent=2))
    backup.write_text(config.read_text())
    keys = {}
    with Host(old, "1-old-pre") as h:
        ok = h.p.poll() is None
        check(f"previous build {old_ref} starts on the pre-upgrade config", ok)
        _, _, cookie = request("POST", "/api/setup", {"username": "fixture", "display_name": "Fixture", "password": "fixture-password-4321"})
        cookie = cookie.split(";")[0]
        for name in ("ops", "tachyon"):
            status, row, _ = request("POST", "/api/identity/keys", {"name": f"{name}-launch", "scopes": ["tether.launch"]}, cookie=cookie)
            assert status == 201, (status, row)
            keys[name] = row["key"]
        status, me, _ = request("GET", "/launch/v1/seats", key=keys["ops"])
        assert status == 200, (status, me)
    # The principal the guard reports for a key is read back from the ledger after a launch, not guessed.
    principals = {"ops": None, "tachyon": None}

    # 2. This build on the upgraded config: grants + bindings. Launch one session per key.
    with Host(new, "2-new-pre-bindings") as h:
        check("this build starts on the pre-upgrade config (upgrade without bindings first)", h.p.poll() is None)
        sessions = {}
        for name in ("ops", "tachyon"):
            status, body, _ = request("POST", "/launch/v1/seats/worker/sessions", {"launch_id": f"rb-{name}", "wait_seconds": 10}, key=keys[name])
            assert status in (200, 201, 202), (status, body)
            sessions[name] = body.get("session") or body.get("id")
    ledgers = list((root / "data").rglob("launches.jsonl"))
    assert len(ledgers) == 1, ledgers
    for line in ledgers[0].read_text().splitlines():
        e = json.loads(line) if line.strip() else {}
        for name in ("ops", "tachyon"):
            if e.get("launch_id") == f"rb-{name}" and e.get("namespace"):
                principals[name] = e["namespace"]
    check("ledger records each launch under its key's principal", all(principals.values()),
          ", ".join(f"{k}={'<set>' if v else None}" for k, v in principals.items()))
    upgraded = json.loads(json.dumps(pre))
    upgraded["tether"]["launch_grants"] = [{"grantee": principals["tachyon"], "owner": principals["ops"], "access": "read"}]
    upgraded["lifecycle_bindings"] = {"shared_host": False, "hooks": {"ops-close": {"principals": [principals["ops"]]}}}
    config.write_text(json.dumps(upgraded, indent=2))
    with Host(new, "3-new-upgraded") as h:
        check("this build starts on the upgraded config (launch_grants + lifecycle_bindings)", h.p.poll() is None)
        status, view, _ = request("GET", f"/launch/v1/sessions/{sessions['ops']}", key=keys["tachyon"])
        check("upgraded: the read grant lets tachyon read ops's session", status == 200, f"status={status}")

    # 3. Rollback by binary alone: refused.
    ok, detail = refuses(old, "4-old-upgraded", "launch_grants")
    check(f"previous build REFUSES the upgraded config (tether.launch_grants is strictly decoded)", ok, detail)

    # 4. Previous build with only lifecycle_bindings: starts, block silently ignored.
    only_bindings = json.loads(json.dumps(pre))
    only_bindings["lifecycle_bindings"] = upgraded["lifecycle_bindings"]
    config.write_text(json.dumps(only_bindings, indent=2))
    with Host(old, "5-old-bindings-only") as h:
        started = h.p.poll() is None
    check("previous build with lifecycle_bindings only: starts and IGNORES the block (hooks apply to every session)", started,
          "top-level key, not decoded by older builds")

    # 5. Restore the backed-up config together with the previous binary: starts on the new build's data.
    config.write_text(backup.read_text())
    with Host(old, "6-old-restored") as h:
        check(f"previous build starts after restoring the pre-upgrade config", h.p.poll() is None)
        status, view, _ = request("GET", f"/launch/v1/sessions/{sessions['ops']}", key=keys["ops"])
        check("previous build reads the session the new build launched (data needs no migration)", status == 200 and view.get("id") == sessions["ops"], f"status={status}")
        status, _, _ = request("GET", f"/launch/v1/sessions/{sessions['ops']}", key=keys["tachyon"])
        check("previous build: isolation is gone after rollback (tachyon reads ops's session without a grant)", status == 200,
              f"status={status}; expected on {old_ref}")

    subprocess.run(["pkill", "-f", str(fake)], check=False)
    failed = [r for r in results if not r[1]]
    print(f"\n{len(results) - len(failed)}/{len(results)} checks passed", flush=True)
    for banned in [k for k in keys.values()]:
        for log in root.glob("*.log"):
            assert banned not in log.read_text(), f"key material in {log.name}"
    return 1 if failed else 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--old-ref", default="0ba77a1")
    args = ap.parse_args()
    with TemporaryDirectory(prefix="tether-rollback-", dir="/tmp") as temp:
        sys.exit(main(Path(temp), args.old_ref))
