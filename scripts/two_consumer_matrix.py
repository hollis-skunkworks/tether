#!/usr/bin/env python3
"""Two-consumer compatibility matrix on one isolated Tether (CW-20261227-0030).

  two_consumer_matrix.py [--evidence FILE]

Starts a throwaway enforce-mode Tether on loopback (its own free port, never the pilot's, a temp root and
data dir, synthetic keys only, agents outlive the host, the fixture ACP agent) shared by two consumers:

  O  (Ops-like)  O.launch = tether.launch, O.presence = tether.presence
  T  (Tachyon)   T.session = tether.session, T.install = tether.install, T.launch = tether.launch

Ops hooks (ops_actor with a fake warden CLI, ops_close and ops_lease against a fake Ops MCP endpoint) are
bound with `lifecycle_bindings` (shared_host) to O.launch's principal only. The host is brought up the way
docs/lifecycle-bindings.md, Adoption, says: first without bindings (keys are issued), then with them.

Every case is checked from both sides: what each consumer may do (allow) and what it may not (deny). The
sessions opened through the owner/chat routes (no launch record) have two rows: (a) a launch key with no grant
on the session key is denied (both O.launch and T.launch against a second session key S2); (b) T.launch,
granted control on T.session, reads, sends to and controls T.session's chat-opened session, and O cannot.
Rows (b) and (b2) need the grants for owner/chat-opened sessions (CW-20261227-0030 item 4, merged from
fleet-ready/grants-20261227), so CHAT_GRANTS is True and they must PASS. --no-chat-grants (a build without
item 4) reports them as XFAIL instead, and an unexpected pass is a FAIL. The mailbox hook is not configured here: it needs a Messaging fake, and it is limited
to the sessions ops-actor selects (covered by cmd/tether/bindings_test.go and scripts/mailbox_proof.py). Prints a table and exits 1 when any check fails. Nothing outside a temp
directory, a short shim directory under /tmp and two loopback ports is touched.
"""
import argparse
from http import client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time

REPO = Path(__file__).resolve().parents[1]
RESERVED_PORTS = {18793}  # the home-laptop pilot; never used as a fixture port
STRIP = ("SUBSTRATE_CONFIG", "XDG_RUNTIME_DIR")
STRIP_PREFIX = ("TETHER_", "OPS_", "MESSAGING_", "MCP_GATEWAY_", "FLEET_")
# Grants reach owner/chat-opened sessions (opened_by, CW-20261227-0030 item 4): merged, so (b) and (b2) must pass.
CHAT_GRANTS = True
RECEIPT_FIELDS = ("workspace", "recovery", "predecessor", "handoff", "first_turn", "controls", "cwd", "snapshot_digest")
BANNED_TEXT = ("#native=", "PRIVATE-GUIDE", "skill_text", "mcp_token", "send_keys", "native_ref", "shim", "parent-secret", "launcher-parent", "tok|")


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


def free_port():
    while True:
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        if port in RESERVED_PORTS:
            continue
        busy = subprocess.run(["lsof", "-nP", f"-iTCP:{port}", "-sTCP:LISTEN"], capture_output=True, text=True).stdout.strip() \
            if shutil.which("lsof") else ""
        if not busy:
            return port


# ------------------------------------------------------------------ fake Ops MCP endpoint

class Ops:
    """Records every JSON-RPC call (ops_lease heartbeats, ops_close session_close_system) with the bearer."""

    def __init__(self):
        self.lock = threading.Lock()
        self.calls = []
        ops = self

        class H(BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def do_POST(self):
                raw = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                try:
                    msg = json.loads(raw)
                except ValueError:
                    msg = {}
                tok = self.headers.get("Authorization", "").removeprefix("Bearer ").strip()
                with ops.lock:
                    ops.calls.append({"token": tok, "method": msg.get("method"), "params": msg.get("params") or {}})
                if "id" not in msg:
                    self.send_response(202)
                    self.end_headers()
                    return
                if msg.get("method") == "initialize":
                    result = {"protocolVersion": "2025-03-26", "capabilities": {"tools": {}}, "serverInfo": {"name": "fake-ops", "version": "1"}}
                else:
                    result = {"content": [{"type": "text", "text": "{\"ok\":true}"}], "isError": False}
                body = json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": result}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        self.port = free_port()
        self.srv = ThreadingHTTPServer(("127.0.0.1", self.port), H)
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.port}/mcp"

    def tool_calls(self, name):
        with self.lock:
            return [c for c in self.calls if c["method"] == "tools/call" and c["params"].get("name") == name]


# ------------------------------------------------------------------ the matrix

class Matrix:
    def __init__(self, root, chat_grants=CHAT_GRANTS):
        self.root = root
        self.chat_grants = chat_grants
        self.rows = []
        self.host = None
        self.ops = Ops()
        self.port = free_port()
        self.origin = f"http://127.0.0.1:{self.port}"

    # -- reporting
    def row(self, area, case, who, expect, ok, detail="", xfail=False):
        status = "PASS" if ok else "FAIL"
        if xfail:  # expected to fail until a pending change lands; an unexpected pass is a failure
            status, detail = ("XFAIL", detail) if not ok else ("FAIL", f"unexpected pass; set CHAT_GRANTS: {detail}")
        self.rows.append({"area": area, "case": case, "who": who, "expect": expect, "result": status, "detail": detail})
        print(f"{status:5} {area:11} {who:10} {expect:5} {case}" + (f"  [{detail}]" if detail else ""), flush=True)

    def table(self):
        lines = ["| result | area | who | expect | case |", "|---|---|---|---|---|"]
        for r in self.rows:
            lines.append(f"| {r['result']} | {r['area']} | {r['who']} | {r['expect']} | {r['case']} |")
        fails = sum(r["result"] == "FAIL" for r in self.rows)
        xfail = sum(r["result"] == "XFAIL" for r in self.rows)
        lines.append("")
        lines.append(f"{len(self.rows) - fails - xfail} passed, {fails} failed, {xfail} expected-fail (of {len(self.rows)}; chat grants {'on' if self.chat_grants else 'off'})")
        return "\n".join(lines), fails

    # -- HTTP
    def call(self, method, path, body=None, key=None, cookie=None, timeout=30):
        c = client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)
        h = {"Content-Type": "application/json", "Origin": self.origin, "X-Requested-With": "XMLHttpRequest", "Accept": "application/json"}
        if key:
            h["Authorization"] = f"Bearer {self.keys[key]}"
        if cookie:
            h["Cookie"] = cookie
        try:
            c.request(method, path, json.dumps(body) if body is not None else None, h)
            r = c.getresponse()
            raw = r.read()
            try:
                v = json.loads(raw) if raw.strip() else {}
            except ValueError:
                v = {"raw": raw[:200].decode(errors="replace")}
            return r.status, v, r.getheader("Set-Cookie")
        finally:
            c.close()

    def st(self, method, path, body=None, key=None):
        code, v, _ = self.call(method, path, body, key)
        return code, v

    def exists(self, sid, owner):
        """A deny row is meaningful only against a real target: sid is set and its owner can read it (200)."""
        if not sid:
            return False
        path = f"/launch/v1/sessions/{sid}" if owner.endswith(".launch") else f"/sessions/{sid}"
        return self.st("GET", path, key=owner)[0] == 200

    def wait(self, cond, seconds=15, step=0.1):
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            v = cond()
            if v:
                return v
            time.sleep(step)
        return cond()

    # -- host
    def build(self):
        self.tether, self.fake = self.root / "tether", self.root / "fake-acp"
        subprocess.run(["go", "build", "-o", self.tether, "./cmd/tether"], cwd=REPO, check=True)
        subprocess.run(["go", "test", "-c", "-o", self.fake, "./internal/host"], cwd=REPO, check=True)
        # The adapter records the NAMES of its environment variables (never values) per session, then runs the
        # fixture agent: how T's sessions are shown to carry no OPS_* or MESSAGING_* env.
        self.envdir = self.root / "agent-env"
        self.envdir.mkdir()
        wrapper = self.root / "adapter.sh"
        wrapper.write_text('#!/bin/sh\nenv | sed -n "s/^\\([A-Za-z_][A-Za-z0-9_]*\\)=.*/\\1/p" | sort > '
                           f'"{self.envdir}/${{TETHER_SESSION_ID:-owner-$$}}.env"\nexec "$@"\n')
        wrapper.chmod(0o755)
        self.calls = self.root / "warden-calls"
        warden = self.root / "warden"
        warden.write_text(f"""#!/bin/sh
echo "$*" >> {self.calls}
case "$1" in request) echo "req_fake granted"; exit 0;; esac
case "$2" in
revoke) exit 0;;
hold)
  A=ops
  while [ $# -gt 0 ]; do case "$1" in --token-out) T="$2";; --status-file) S="$2";; --state-dir) D="$2";; --sub) U="$2";; --audience) A="$2";; esac; shift; done
  [ -f "$D/session.parent" ] || echo "parent-secret" > "$D/session.parent"
  echo "tok|$U|$A" > "$T"; echo '{{"first_jti":"jti-'$$'","family":"fam-'$U'","state":"active"}}' > "$S"
  trap 'exit 0' TERM; while :; do sleep 0.2; done;;
esac
""")
        warden.chmod(0o755)
        cred = self.root / "launcher.parent"
        cred.write_text("launcher-parent")
        cred.chmod(0o600)
        closetok = self.root / "ops-close.token"
        closetok.write_text("close-token-synthetic")
        closetok.chmod(0o600)
        boot = self.root / "boot" / "worker"
        boot.mkdir(parents=True)
        (boot / "launch.json").write_text(json.dumps({
            "schema": "seat-launch/0", "seat": "worker", "name": "worker", "shape": "concurrent", "max_sessions": 12,
            "runtime": "claude", "acp": {"adapter": "claude", "protocol": 1}, "env": {"SEATHOST_FAKE_ACP": "1"}}))
        catalog = self.root / "catalog.json"
        catalog.write_text(json.dumps({"revision": "r1", "templates": [{"id": "assistant", "name": "Assistant", "summary": "helps", "instructions": "PRIVATE-GUIDE", "skills": []}],
                                       "profiles": [{"id": "claude", "label": "Claude", "model": "sonnet"}], "skill_text": {}}))
        # Unix socket paths are short: the shims get their own directory under /tmp.
        self.shims = Path(tempfile.mkdtemp(prefix="tcm", dir="/tmp"))
        self.actors = self.root / "actors"
        self.base = {
            "tether": {"boot_root": str(self.root / "boot"), "root": str(self.root / "data"), "owner": "operator",
                       "shim_dir": str(self.shims), "agents_outlive_host": True, "install_catalog": str(catalog),
                       "adapters": {"claude": [str(wrapper), str(self.fake), "-test.run=^$"]}},
            "database": {"sqlite": {"path": str(self.root / "identity.db")},
                         "stores": {"chat": {"driver": "sqlite", "sqlite": {"path": str(self.root / "data" / "data" / "chat.db")}}}},
            "httphost": {"addr": f"127.0.0.1:{self.port}"},
            "identity": {"setup": "http", "bcrypt_cost": 4, "key_file": str(self.root / "identity.key")},
            "auth": {"mode": "enforce"}}
        self.hooks = {
            "ops_actor": {"warden_cmd": str(warden), "warden_url": "https://warden.invalid", "agent_credential": str(cred),
                          "agent_sub": "agent:tether/matrix", "state_root": str(self.actors)},
            "ops_close": {"url": self.ops.url, "token_file": str(closetok), "actor": "agent:tether/matrix-close", "spool_dir": str(self.root / "close-spool")},
            "ops_lease": {"url": self.ops.url, "interval_seconds": 1, "always_seats": ["worker"]}}
        self.config = self.root / "tether.json"

    def start_host(self):
        out = subprocess.run(["lsof", "-nP", f"-iTCP:{self.port}", "-sTCP:LISTEN"], capture_output=True, text=True).stdout if shutil.which("lsof") else ""
        assert not out.strip(), f"port {self.port} in use:\n{out}"
        env = {k: v for k, v in os.environ.items() if k not in STRIP and not k.startswith(STRIP_PREFIX)}
        env["SUBSTRATE_CONFIG"] = str(self.config)
        log = (self.root / "host.log").open("ab")
        self.host = subprocess.Popen([str(self.tether), "serve"], cwd=self.root, stdout=log, stderr=log, env=env, start_new_session=True)
        log.close()

        def up():
            if self.host.poll() is not None:
                raise RuntimeError("tether exited:\n" + (self.root / "host.log").read_text()[-3000:])
            try:
                return self.call("GET", "/healthz")[0] == 200
            except OSError:
                return False
        if not self.wait(up, 30):
            raise RuntimeError("tether did not start; see host.log")

    def stop_host(self):
        if self.host and self.host.poll() is None:
            self.host.send_signal(signal.SIGTERM)
            try:
                self.host.wait(20)
            except subprocess.TimeoutExpired:
                self.host.kill()
                self.host.wait()

    def cleanup(self):
        self.stop_host()
        # Agents outlive the host: end every process started from this run's temp root or shim dir.
        for marker in (str(self.root), str(self.shims)):
            subprocess.run(["pkill", "-f", marker], check=False)
        self.ops.srv.shutdown()
        shutil.rmtree(self.shims, ignore_errors=True)

    # -- helpers on the API
    def launch(self, who, launch_id, context=None):
        body = {"launch_id": launch_id, "context": context or {"workstream_id": f"ws-{who}"}, "wait_seconds": 15}
        return self.st("POST", "/launch/v1/seats/worker/sessions", body, who)

    def turn_state(self, who, sid, turn):
        code, v = self.st("GET", f"/launch/v1/sessions/{sid}/turns/{turn}", key=who)
        return v.get("state") if code == 200 else None

    def idle(self, who, sid):
        return self.wait(lambda: (lambda v: v if v.get("state") in ("idle", "running") and not v.get("active_run") else None)(
            self.st("GET", f"/launch/v1/sessions/{sid}", key=who)[1]), 20)

    def env_names(self, sid):
        f = self.envdir / f"{sid}.env"
        return set(f.read_text().split()) if f.exists() else None

    def chat_turn(self, conv, text):
        code, att = self.st("POST", f"/chat/v1/conversations/{conv}/attachments", {"role": "controller", "stream": "deltas"}, "T.session")
        if code != 201:
            return False, f"attach {code}"
        aid = att["attachment_id"]
        code, _ = self.st("POST", f"/chat/v1/conversations/{conv}/turns", {"attachment": aid, "text": text}, "T.session")
        if code != 202:
            return False, f"turn {code}"
        c = client.HTTPConnection("127.0.0.1", self.port, timeout=15)
        c.request("GET", f"/chat/v1/conversations/{conv}/events?attachment={aid}&after=0",
                  headers={"Authorization": "Bearer " + self.keys["T.session"], "Origin": self.origin, "X-Requested-With": "XMLHttpRequest"})
        r = c.getresponse()
        got = ""
        try:
            while True:
                line = r.fp.readline().decode(errors="replace")
                if not line:
                    break
                if not line.startswith("data: "):
                    continue
                ev = json.loads(line[6:])
                if ev.get("verb") == "part.delta" and not ev.get("kind"):
                    got += ev.get("text", "")
                if ev.get("verb") == "part.end" and ev.get("final"):
                    got += (ev["final"] or {}).get("text", "")
                if ev.get("verb") == "run.finish":
                    break
        finally:
            c.close()
        return "Hi there" in got, f"stream text {got!r}"

    # -- the run
    def run(self):
        self.build()
        # Phase 0 (adoption step 1): no bindings, no hooks. Issue the synthetic keys.
        self.config.write_text(json.dumps(self.base, indent=2))
        self.keys = {}
        self.start_host()
        _, _, cookie = self.call("POST", "/api/setup", {"username": "fixture", "display_name": "Fixture", "password": "fixture-password-4321"})
        cookie = cookie.split(";")[0]
        self.principal = {}
        for name, scope in (("O.launch", "tether.launch"), ("O.presence", "tether.presence"), ("T.session", "tether.session"),
                            ("T.install", "tether.install"), ("T.launch", "tether.launch"),
                            ("S2.session", "tether.session")):
            code, row, _ = self.call("POST", "/api/identity/keys", {"name": name.replace(".", "-"), "scopes": [scope]}, cookie=cookie)
            assert code == 201, (code, row)
            self.keys[name] = row["key"]
            self.principal[name] = "key:" + (row.get("credential") or row)["id"]
        self.stop_host()

        # Phase 1 (adoption step 2): Ops hooks bound to O.launch only; shared_host refuses an unbound hook. One grant:
        # T.launch controls what T.session opens (row b). S2.session, a second owner key, has no grant (row a).
        cfg = json.loads(json.dumps(self.base))
        cfg.update(self.hooks)
        cfg["lifecycle_bindings"] = {"shared_host": True, "hooks": {h: {"principals": [self.principal["O.launch"]]} for h in ("ops-actor", "ops-close", "ops-lease")}}
        cfg["tether"]["launch_grants"] = [{"grantee": self.principal["T.launch"], "owner": self.principal["T.session"], "access": "control"}]
        self.config.write_text(json.dumps(cfg, indent=2))
        self.start_host()
        self.row("setup", "host starts in enforce mode with ops hooks bound to O and shared_host", "host", "allow", True,
                 f"port {self.port}, root {self.root.name}")

        self.scopes()
        o1, t1 = self.sessions()
        tchat = self.tachyon(t1)
        self.cross(o1, t1)
        self.presence(o1, t1, tchat)
        self.ops_flows(o1, t1, tchat)
        self.chat_opened(tchat)
        self.bindings(o1, t1, tchat)
        self.close(o1, t1)
        self.stop_host()
        text = (self.root / "host.log").read_text()
        leaked = [k for k, v in self.keys.items() if v in text] + [b for b in ("close-token-synthetic", "parent-secret", "launcher-parent") if b in text]
        self.row("hygiene", "no key, token or parent credential in the host log", "host", "deny", not leaked, ",".join(leaked))

    def scopes(self):
        deny = [("GET", "/chat/v1/conversations/x/events"), ("POST", "/chat/v1/conversations/x/attachments"),
                ("POST", "/terminal/seats/worker/sessions"), ("GET", "/terminal/sessions/x"),
                ("GET", "/installations"), ("POST", "/installations"), ("GET", "/seats"), ("POST", "/seats/worker/sessions"),
                ("POST", "/seats/worker/send"), ("GET", "/sessions/x"), ("GET", "/approvals")]
        for who in ("O.launch", "O.presence"):
            got = [(m, p, self.st(m, p, {} if m == "POST" else None, who)[0]) for m, p in deny]
            bad = [g for g in got if g[2] != 403]
            self.row("scope", "refused on /chat/v1, /terminal, /installations and owner routes (403)", who, "deny", not bad, str(bad) if bad else f"{len(got)} routes")
        code = self.st("GET", "/presence/v1/sessions", key="O.launch")[0]
        self.row("scope", "launch key does not reach /presence/v1", "O.launch", "deny", code == 403, f"{code}")
        code = self.st("GET", "/launch/v1/seats", key="O.presence")[0]
        self.row("scope", "presence key does not reach /launch/v1", "O.presence", "deny", code == 403, f"{code}")
        for who in ("T.session", "T.install"):
            code = self.st("GET", "/launch/v1/seats", key=who)[0]
            self.row("scope", "does not reach /launch/v1", who, "deny", code == 403, f"{code}")
        code = self.st("GET", "/installations", key="T.session")[0]
        self.row("scope", "session key does not reach /installations", "T.session", "deny", code == 403, f"{code}")
        code = self.st("GET", "/chat/v1/conversations/x/events", key="T.install")[0]
        self.row("scope", "install key does not reach /chat/v1", "T.install", "deny", code == 403, f"{code}")
        got = [(m, p, self.st(m, p, {} if m == "POST" else None, "T.launch")[0]) for m, p in deny if not p.startswith("/installations")]
        bad = [g for g in got if g[2] != 403]
        self.row("scope", "T's launch key is refused on chat, terminal and owner routes", "T.launch", "deny", not bad, str(bad) if bad else f"{len(got)} routes")
        code = self.st("GET", "/terminal/sessions/none", key="T.session")[0]
        self.row("scope", "session key passes the guard on /terminal (404 for an unknown id, not 403)", "T.session", "allow", code == 404, f"{code}")

    def sessions(self):
        code, o1 = self.launch("O.launch", "job-1", {"workstream_id": "ws-ops", "correlation_id": "c-ops"})
        self.row("launch", "O opens a session (launch_id job-1)", "O.launch", "allow", code in (200, 201) and o1.get("id"), f"{code} {o1.get('state')}")
        code, t1 = self.launch("T.launch", "job-1", {"workstream_id": "ws-tachyon"})
        self.row("launch", "T opens its own session with the SAME launch_id (scoped per principal)", "T.launch", "allow",
                 code in (200, 201) and t1.get("id") and t1["id"] != o1.get("id") and not t1.get("replayed"), f"{code} distinct={t1.get('id') != o1.get('id')}")
        code, again = self.launch("O.launch", "job-1", {"workstream_id": "ws-ops", "correlation_id": "c-ops"})
        self.row("launch", "O replays job-1: same session, replayed true", "O.launch", "allow", code in (200, 201) and again.get("id") == o1["id"] and again.get("replayed") is True, f"{code}")
        code, v = self.launch("O.launch", "job-1", {"workstream_id": "ws-other"})
        self.row("launch", "O changes input under job-1: 409 launch_conflict", "O.launch", "deny", code == 409 and v.get("code") == "launch_conflict", f"{code} {v.get('code')}")
        self.idle("O.launch", o1["id"])
        self.idle("T.launch", t1["id"])
        return o1["id"], t1["id"]

    def tachyon(self, t1):
        code, st = self.st("POST", "/seats/worker/sessions", {}, "T.session")
        ok = code == 200 and st.get("id") and st.get("conversation_id")
        self.row("tachyon", "T opens a chat session on the owner route", "T.session", "allow", ok, f"{code}")
        tchat, conv = st.get("id"), st.get("conversation_id")
        ok, detail = self.chat_turn(conv, "hello")
        self.row("tachyon", "T chat: attach, turn, stream reply on /chat/v1", "T.session", "allow", ok, detail)
        for who in ("O.launch", "O.presence"):
            code = self.st("POST", f"/chat/v1/conversations/{conv}/attachments", {"role": "controller"}, who)[0]
            self.row("tachyon", "O's key attaching to T's conversation is refused", who, "deny", bool(conv) and code == 403, f"{code} conv={'set' if conv else None}")
        code, v = self.st("GET", "/installations", key="T.install")
        self.row("tachyon", "T install key lists installations", "T.install", "allow", code == 200, f"{code}")
        code, v = self.st("POST", "/installations", {"revision": "r1", "workspace": "matrix-lab", "profile": "claude", "definition": "assistant", "name": "Lab"}, "T.install")
        self.row("tachyon", "T install key installs an agent (201)", "T.install", "allow", code == 201, f"{code}")
        code, v = self.st("GET", "/installations", key="T.install")
        names = [i.get("workspace") for i in v.get("installations", [])] if code == 200 else []
        self.row("tachyon", "the installed agent is listed", "T.install", "allow", "matrix-lab" in names, f"{names}")
        code, v = self.st("POST", "/launch/v1/seats/worker/send", {"text": "hello", "session": t1, "client_request_id": "t-r1"}, "T.launch")
        self.row("tachyon", "T launch key sends to its own launched session", "T.launch", "allow", code == 202 and v.get("result") == "delivered", f"{code} {v.get('result')}")
        done = self.wait(lambda: self.turn_state("T.launch", t1, "t-r1") == "completed", 15)
        self.row("tachyon", "T's turn completes", "T.launch", "allow", bool(done), f"{self.turn_state('T.launch', t1, 't-r1')}")
        return tchat

    def cross(self, o1, t1):
        for who, mine, theirs, owner in (("T.launch", t1, o1, "O.launch"), ("O.launch", o1, t1, "T.launch")):
            target = self.exists(theirs, owner)
            reads = {p: self.st("GET", p.format(id=theirs), key=who)[0] for p in
                     ("/launch/v1/sessions/{id}", "/launch/v1/sessions/{id}/checkpoints", "/launch/v1/sessions/{id}/turns",
                      "/launch/v1/sessions/{id}/capabilities", "/launch/v1/sessions/{id}/readiness")}
            self.row("isolation", "cannot read the other consumer's session (404 on view, checkpoints, turns, capabilities, readiness)", who, "deny",
                     target and all(c == 404 for c in reads.values()), f"target={target} {sorted(set(reads.values()))}")
            code, lst = self.st("GET", "/launch/v1/sessions", key=who)
            ids = [s.get("id") for s in lst.get("sessions", [])]
            self.row("isolation", "GET /sessions lists own sessions only", who, "allow", code == 200 and mine in ids and theirs not in ids, f"{len(ids)} listed")
            code, seats = self.st("GET", "/launch/v1/seats", key=who)
            sids = [s["id"] for seat in seats.get("seats", []) for s in seat.get("sessions") or []]
            self.row("isolation", "GET /seats shows own session ids only", who, "allow", code == 200 and theirs not in sids and mine in sids, "")
            code, ev = self.st("GET", "/launch/v1/events?after=0&limit=500", key=who)
            evs = {e.get("session") for e in ev.get("events", [])}
            self.row("isolation", "GET /events carries own launches only", who, "allow", code == 200 and theirs not in evs and mine in evs, "")
            controls = {}
            for path, body in (("send", {"text": "x", "client_request_id": "evil"}), ("stop", {}), ("interrupt", {}), ("checkpoint", {}), ("restart", {})):
                controls[path] = self.st("POST", f"/launch/v1/sessions/{theirs}/{path}", body, who)[0]
            controls["seat-send"] = self.st("POST", "/launch/v1/seats/worker/send", {"text": "x", "session": theirs, "queue": True, "sender": "evil"}, who)[0]
            controls["DELETE"] = self.st("DELETE", f"/launch/v1/sessions/{theirs}", key=who)[0]
            self.row("isolation", "cannot control the other consumer's session (send, stop, interrupt, checkpoint, restart, seat send, close)", who, "deny",
                     target and all(c in (403, 404) for c in controls.values()), f"target={target} {json.dumps(controls)}")
        # Nothing the denied calls tried reached the agents.
        for who, sid in (("O.launch", o1), ("T.launch", t1)):
            self.row("isolation", "no 'evil' turn landed on the session", who, "allow", self.turn_state(who, sid, "evil") is None, "")

    def presence(self, o1, t1, tchat):
        code, v = self.st("GET", "/presence/v1/sessions", key="O.presence")
        ids = [s.get("id") for s in v.get("sessions", [])]
        self.row("presence", "presence lists BOTH consumers' launched sessions", "O.presence", "allow", code == 200 and o1 in ids and t1 in ids, f"{len(ids)} listed")
        for sid, label in ((o1, "O's"), (t1, "T's")):
            code, view = self.st("GET", f"/presence/v1/sessions/{sid}", key="O.presence")
            leaked = [f for f in RECEIPT_FIELDS if f in view] + [b for b in BANNED_TEXT if b in json.dumps(view)]
            self.row("presence", f"presence view of {label} session is the redacted launcher view", "O.presence", "allow", code == 200 and not leaked, f"{code} leaked={leaked}")
        code, ev = self.st("GET", "/presence/v1/events?after=0&limit=500", key="O.presence")
        ev_code = code
        evs = {e.get("session") for e in ev.get("events", [])}
        self.row("presence", "presence events cover both consumers", "O.presence", "allow", code == 200 and {o1, t1} <= evs, "")
        # Native session references: the owners' own events carry them (#native=<id>); presence never does.
        natives = set()
        for who in ("O.launch", "T.launch"):
            for e in self.st("GET", "/launch/v1/events?after=0&limit=500", key=who)[1].get("events", []):
                ref = e.get("transcript_ref") or ""
                if "#native=" in ref:
                    natives.add(ref.split("#native=", 1)[1])
        preads = [self.st("GET", "/presence/v1/sessions?include_closed=1", key="O.presence")] + \
                 [self.st("GET", f"/presence/v1/sessions/{sid}", key="O.presence") for sid in (o1, t1, tchat)]
        reads_ok = ev_code == 200 and bool(ev.get("events")) and all(c == 200 for c, _ in preads)
        raw = json.dumps([ev] + [b for _, b in preads])
        leaked = sorted(n for n in natives if n in raw) + (["#native="] if "#native=" in raw else [])
        self.row("presence", "presence events and views carry no native session reference (owners' events do)", "O.presence", "deny",
                 reads_ok and bool(natives) and not leaked, f"reads_ok={reads_ok} {len(natives)} native refs seen by owners, leaked={leaked}")
        # Principal policy: presence carries no principal and no principal id anywhere; actor is owner, system or launcher.
        ids = [k for k, p in self.principal.items() if p in raw]
        actors = sorted({e.get("actor") for e in ev.get("events", []) if e.get("actor")})
        has_principal = any("principal" in e for e in ev.get("events", []))
        self.row("presence", "presence carries no principal field or principal id; actor is owner/system/launcher", "O.presence", "deny",
                 reads_ok and not ids and not has_principal and set(actors) <= {"owner", "system", "launcher"}, f"reads_ok={reads_ok} ids={ids} principal_field={has_principal} actors={actors}")
        writes = {f"{m} {p}": self.st(m, p, {}, "O.presence")[0] for m, p in
                  (("POST", "/presence/v1/seats/worker/sessions"), ("POST", "/presence/v1/seats/worker/send"), ("DELETE", f"/presence/v1/sessions/{t1}"),
                   ("POST", f"/presence/v1/sessions/{t1}/send"), ("GET", f"/presence/v1/sessions/{t1}/checkpoints"), ("GET", f"/presence/v1/sessions/{t1}/turns"))}
        target = self.exists(t1, "T.launch")
        self.row("presence", "presence changes nothing and reads no checkpoints/turns", "O.presence", "deny", target and all(c in (404, 405) for c in writes.values()), f"target={target} {json.dumps(writes)}")

    def ops_flows(self, o1, t1, tchat):
        # Router send: the router reads presence, Ops sends with its launch key and a sender label.
        code, v = self.st("GET", "/presence/v1/sessions?workstream_id=ws-ops", key="O.presence")
        found = [s.get("id") for s in v.get("sessions", [])]
        self.row("ops", "router finds O's session through presence (workstream filter)", "O.presence", "allow", found == [o1], f"{found == [o1]}")
        body = {"text": "hello", "session": o1, "client_request_id": "r1", "sender": "ops-router"}
        code, v = self.st("POST", "/launch/v1/seats/worker/send", body, "O.launch")
        self.row("ops", "router send (seat send, sender ops-router) delivered", "O.launch", "allow", code == 202 and v.get("result") == "delivered", f"{code} {v.get('result')}")
        code, v = self.st("POST", "/launch/v1/seats/worker/send", body, "O.launch")
        self.row("ops", "retry of the same client_request_id lands once (duplicate)", "O.launch", "allow", code == 202 and v.get("duplicate") is True, f"{code} dup={v.get('duplicate')}")
        ok = self.wait(lambda: self.turn_state("O.launch", o1, "r1") == "completed", 15)
        self.row("ops", "the routed turn completes", "O.launch", "allow", bool(ok), f"{self.turn_state('O.launch', o1, 'r1')}")
        # Queue: a slow turn, then a non-queued send is refused busy and a queued one is held.
        code, v = self.st("POST", "/launch/v1/seats/worker/send", {"text": "slow", "session": o1, "client_request_id": "q0"}, "O.launch")
        busy = self.wait(lambda: self.st("GET", f"/launch/v1/sessions/{o1}", key="O.launch")[1].get("active_run"), 5)
        code, v = self.st("POST", "/launch/v1/seats/worker/send", {"text": "now", "session": o1, "client_request_id": "q1"}, "O.launch")
        self.row("ops", "non-queued send to a busy agent: 409 run_active", "O.launch", "deny", bool(busy) and code == 409 and v.get("code") == "run_active", f"{code} {v.get('code')}")
        code, v = self.st("POST", "/launch/v1/seats/worker/send", {"text": "after", "session": o1, "queue": True, "client_request_id": "q2"}, "O.launch")
        self.row("ops", "queued send while busy: result queued", "O.launch", "allow", code == 202 and v.get("result") == "queued", f"{code} {v.get('result')}")
        ok = self.wait(lambda: self.turn_state("O.launch", o1, "q2") == "completed", 20)
        self.row("ops", "the queued turn runs after the busy one", "O.launch", "allow", bool(ok), f"{self.turn_state('O.launch', o1, 'q2')}")
        # Steer into a running turn.
        code, caps = self.st("GET", f"/launch/v1/sessions/{o1}/capabilities", key="O.launch")
        steer = (caps.get("controls") or {}).get("steer")
        self.st("POST", f"/launch/v1/sessions/{o1}/send", {"text": "hold-steer", "client_request_id": "s0", "mode": "queue"}, "O.launch")
        self.wait(lambda: self.st("GET", f"/launch/v1/sessions/{o1}", key="O.launch")[1].get("active_run"), 5)
        code, v = self.wait(lambda: (lambda r: r if r[0] == 202 else None)(
            self.st("POST", f"/launch/v1/sessions/{o1}/send", {"text": "check the tests too", "client_request_id": "s1", "mode": "steer"}, "O.launch")), 5) or (0, {})
        self.row("ops", "steer into the running turn: steered", "O.launch", "allow", steer == "supported" and code == 202 and v.get("result") == "steered", f"caps={steer} {code} {v.get('result')}")
        target = self.exists(t1, "T.launch")
        code, v = self.st("POST", f"/launch/v1/sessions/{t1}/send", {"text": "check", "client_request_id": "s9", "mode": "steer"}, "O.launch")
        self.row("ops", "O cannot steer T's session", "O.launch", "deny", target and code in (403, 404), f"target={target} {code}")
        self.wait(lambda: self.turn_state("O.launch", o1, "s0") == "completed", 15)
        # Reattach after a host restart: the agent outlives the host and comes back with the same incarnation.
        before = self.st("GET", f"/launch/v1/sessions/{o1}", key="O.launch")[1]
        tbefore = self.st("GET", f"/launch/v1/sessions/{t1}", key="T.launch")[1]
        self.stop_host()
        self.start_host()
        after = self.wait(lambda: (lambda v: v if v.get("process_alive") and v.get("state") in ("idle", "running") else None)(
            self.st("GET", f"/launch/v1/sessions/{o1}", key="O.launch")[1]), 20) or {}
        self.row("ops", "after host restart O's session reattaches (same incarnation, process alive)", "O.launch", "allow",
                 after.get("started_at") == before.get("started_at") and after.get("process_alive") is True, f"state={after.get('state')}")
        tafter = self.wait(lambda: (lambda v: v if v.get("process_alive") else None)(self.st("GET", f"/launch/v1/sessions/{t1}", key="T.launch")[1]), 20) or {}
        self.row("ops", "after host restart T's session reattaches too", "T.launch", "allow", tafter.get("started_at") == tbefore.get("started_at"), "")
        target = self.exists(o1, "O.launch")
        code = self.st("GET", f"/launch/v1/sessions/{o1}", key="T.launch")[0]
        self.row("ops", "isolation holds after restart: T still cannot read O's session", "T.launch", "deny", target and code == 404, f"target={target} {code}")
        code, v = self.launch("O.launch", "job-1", {"workstream_id": "ws-ops", "correlation_id": "c-ops"})
        self.row("ops", "replay after restart returns the same session", "O.launch", "allow", v.get("id") == o1 and v.get("replayed") is True, f"{code}")
        code, v = self.st("POST", "/launch/v1/seats/worker/send", {"text": "hello", "session": o1, "client_request_id": "r1", "sender": "ops-router"}, "O.launch")
        self.row("ops", "retry of r1 after restart is still a duplicate", "O.launch", "allow", code == 202 and v.get("duplicate") is True, f"{code} dup={v.get('duplicate')}")
        code, v = self.st("POST", "/launch/v1/seats/worker/send", {"text": "hello", "session": o1, "client_request_id": "r2", "sender": "ops-router"}, "O.launch")
        ok = code == 202 and self.wait(lambda: self.turn_state("O.launch", o1, "r2") == "completed", 15)
        self.row("ops", "router send after restart delivered and completed", "O.launch", "allow", bool(ok), f"{code} {v.get('result')}")
        code, st = self.st("GET", f"/sessions/{tchat}", key="T.session")
        self.row("tachyon", "T's chat session is still served on the owner route after restart", "T.session", "allow", code == 200, f"{code}")

    def chat_opened(self, tchat):
        """Sessions opened through the owner/chat routes have no launch record. (a) No grant: denied. (b) T.launch with
        a control grant on T.session: read, send, control; O still denied. tchat was opened before the host restart."""
        code, s2 = self.st("POST", "/seats/worker/sessions", {}, "S2.session")
        schat = s2.get("id")

        def reach(who, sid, tag):
            return {"read": self.st("GET", f"/launch/v1/sessions/{sid}", key=who)[0],
                    "seat-send": self.st("POST", "/launch/v1/seats/worker/send", {"text": "report", "session": sid, "queue": True, "client_request_id": tag}, who)[0],
                    "control": self.st("POST", f"/launch/v1/sessions/{sid}/checkpoint", {}, who)[0]}
        denied = lambda r: all(c in (403, 404) for c in r.values())
        s2_ok = code == 200 and bool(schat) and self.exists(schat, "S2.session")
        r = reach("T.launch", schat, "a1") if s2_ok else {"open": code}
        self.row("chat-opened", "(a) no grant: T.launch cannot read, send to or control S2.session's chat-opened session", "T.launch", "deny", s2_ok and denied(r), json.dumps(r))
        for sid, owner in ((tchat, "T.session"), (schat, "S2.session")):
            target = self.exists(sid, owner)
            r = reach("O.launch", sid, "a2") if target else {"target": None}
            self.row("chat-opened", f"(a) no grant: O.launch cannot read, send to or control {owner}'s chat-opened session", "O.launch", "deny", target and denied(r), json.dumps(r))
        # (b) the grant T.launch -> T.session (control).
        code_r, view = self.st("GET", f"/launch/v1/sessions/{tchat}", key="T.launch")
        code_s, sent = self.st("POST", "/launch/v1/seats/worker/send", {"text": "report", "session": tchat, "client_request_id": "b1", "sender": "tachyon-child"}, "T.launch")
        done = code_s == 202 and self.wait(lambda: self.turn_state("T.launch", tchat, "b1") == "completed", 15)
        code_c = self.st("POST", f"/launch/v1/sessions/{tchat}/checkpoint", {}, "T.launch")[0]
        ok = code_r == 200 and view.get("id") == tchat and code_s == 202 and bool(done) and code_c in (200, 201, 202)
        self.row("chat-opened", "(b) grant T.launch->T.session control: reads, sends to (turn completes) and controls T's chat-opened session, after a host restart",
                 "T.launch", "allow", ok, f"read {code_r}, send {code_s} {sent.get('result')}, turn {'completed' if done else self.turn_state('T.launch', tchat, 'b1')}, checkpoint {code_c}",
                 xfail=not self.chat_grants)
        gev = [e for e in self.st("GET", "/launch/v1/events?after=0&limit=1000", key="T.launch")[1].get("events", []) if e.get("session") == tchat]
        self.row("chat-opened", "(b2) T.launch (a grantee, not the owner) reads the chat-opened session's events without the native reference",
                 "T.launch", "allow", bool(gev) and "#native=" not in json.dumps(gev), f"{len(gev)} events", xfail=not self.chat_grants)
        ev_code, ev = self.st("GET", "/launch/v1/events?after=0&limit=1000", key="O.launch")
        self.row("chat-opened", "(b) O sees no events of T's chat-opened session", "O.launch", "deny",
                 ev_code == 200 and bool(gev) and tchat not in {e.get("session") for e in ev.get("events", [])}, f"{ev_code} grantee-sees={len(gev)}")

    def bindings(self, o1, t1, tchat):
        o_env, t_env, c_env = self.env_names(o1), self.env_names(t1), self.env_names(tchat)

        def ops(names):
            return sorted(n for n in names or () if n.startswith(("OPS_", "MESSAGING_", "MCP_GATEWAY_", "FLEET_")))
        self.row("bindings", "O's launched session gets the Ops actor env (OPS_*)", "O.launch", "allow", o_env is not None and "OPS_TOKEN_FILE" in o_env, f"{ops(o_env)}")
        self.row("bindings", "T's launched session has no OPS_*/MESSAGING_* env", "T.launch", "deny", t_env is not None and not ops(t_env), f"{ops(t_env)}")
        self.row("bindings", "T's chat-opened session has no OPS_*/MESSAGING_* env", "T.session", "deny", c_env is not None and not ops(c_env), f"{ops(c_env) if c_env is not None else 'no env file'}")
        adir = self.actors / "actors"  # <state_root>/actors/<session id>
        actor_dirs = sorted(p.name for p in adir.iterdir()) if adir.exists() else []
        self.row("bindings", "an actor dir exists for O's session (state_root/actors/<id>)", "O.launch", "allow", o1 in actor_dirs, f"{len(actor_dirs)} dirs")
        self.row("bindings", "no actor dir for T's sessions", "T.*", "deny", t1 not in actor_dirs and tchat not in actor_dirs and actor_dirs == [o1], "")
        holds = [l for l in (self.calls.read_text() if self.calls.exists() else "").splitlines() if l.startswith("actor hold")]
        self.row("bindings", "warden holds O's session actor, again at reattach after restart", "O.launch", "allow",
                 len(holds) >= 2 and all(f"session:tether/worker/{o1} " in l for l in holds), f"{len(holds)} holds")
        calls = self.calls.read_text() if self.calls.exists() else ""
        self.row("bindings", "no warden call names T's sessions", "T.*", "deny", bool(holds) and t1 not in calls and tchat not in calls, f"{len(holds)} warden holds recorded")
        leases = self.wait(lambda: [c for c in self.ops.tool_calls("session_heartbeat") if o1 in c["token"]], 6)
        others = [c for c in self.ops.tool_calls("session_heartbeat") if o1 not in c["token"]]
        self.row("bindings", "Ops lease heartbeats for O's session (its own token)", "O.launch", "allow", bool(leases), f"{len(leases or [])} beats")
        self.row("bindings", "no lease heartbeat for any other session", "T.*", "deny", bool(leases) and not others, f"{len(others)} others, {len(leases or [])} O beats")

    def close(self, o1, t1):
        code = self.st("DELETE", f"/launch/v1/sessions/{o1}", key="O.launch")[0]
        self.row("ops", "O closes its session", "O.launch", "allow", code in (200, 204), f"{code}")
        code, v = self.launch("O.launch", "job-1", {"workstream_id": "ws-ops", "correlation_id": "c-ops"})
        self.row("ops", "replay of the closed launch returns it closed (no new session)", "O.launch", "allow",
                 v.get("id") == o1 and (v.get("closed") is True or v.get("launch_state") == "closed"), f"{code} {v.get('launch_state')}")
        code = self.st("DELETE", f"/launch/v1/sessions/{t1}", key="T.launch")[0]
        t_closed = code in (200, 204)
        self.row("tachyon", "T closes its session", "T.launch", "allow", t_closed, f"{code}")
        closes = self.wait(lambda: [c for c in self.ops.tool_calls("session_close_system") if c["params"].get("arguments", {}).get("session") == o1], 15)
        self.row("bindings", "ops_close sends session_close_system for O's session", "O.launch", "allow", bool(closes), f"{len(closes or [])}")
        time.sleep(2)
        tcloses = [c for c in self.ops.tool_calls("session_close_system") if c["params"].get("arguments", {}).get("session") != o1]
        own = [e for e in self.st("GET", "/launch/v1/events?after=0&limit=1000", key="O.launch")[1].get("events", [])
               if e.get("session") == o1 and e.get("kind") == "session.closed"]
        pev = self.st("GET", "/presence/v1/events?after=0&limit=1000", key="O.presence")[1]
        pclosed = [e for e in pev.get("events", []) if e.get("session") == o1 and e.get("kind") == "session.closed"]
        ids = [k for k, p in self.principal.items() if p in json.dumps(pev)]
        self.row("presence", "after close: the owner's event names it in actor and principal; presence shows actor launcher, no principal", "O.presence", "deny",
                 bool(own) and own[0].get("actor") == self.principal["O.launch"] and own[0].get("principal") == self.principal["O.launch"]
                 and bool(pclosed) and pclosed[0].get("actor") == "launcher" and "principal" not in pclosed[0] and not ids,
                 f"owner actor={'principal' if own and own[0].get('actor') == self.principal['O.launch'] else own[:1]}, presence actor={pclosed[0].get('actor') if pclosed else None}, ids={ids}")
        self.row("bindings", "no session_close_system for T's sessions", "T.*", "deny", t_closed and bool(closes) and not tcloses, f"{len(tcloses)} for T, {len(closes or [])} for O")
        calls = self.calls.read_text() if self.calls.exists() else ""
        revokes = [l for l in calls.splitlines() if l.startswith("actor revoke")]
        self.row("bindings", "warden revoke for O's actor on close; none for T", "O/T", "allow",
                 len(revokes) == 1 and f"session:tether/worker/{o1} " in revokes[0] and t1 not in calls, f"{len(revokes)} revokes")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--evidence", help="write the table and the rows (JSON) to this file")
    ap.add_argument("--keep", action="store_true", help="keep the temp root (host log, config) for inspection")
    ap.add_argument("--chat-grants", dest="chat_grants", action="store_true", default=CHAT_GRANTS,
                    help="row (b) must pass: grants reach owner/chat-opened sessions")
    ap.add_argument("--no-chat-grants", dest="chat_grants", action="store_false", help="row (b) is expected to fail")
    args = ap.parse_args()
    rev = revision()
    print(f"two_consumer_matrix {rev}", flush=True)
    root = Path(tempfile.mkdtemp(prefix="tether-2c-", dir="/tmp"))
    m = Matrix(root, args.chat_grants)
    fails = 1
    try:
        m.run()
    except Exception as e:  # a crash is a failure row, never a silent pass
        import traceback
        traceback.print_exc()
        m.row("harness", f"run aborted: {type(e).__name__}: {str(e)[:200]}", "-", "allow", False)
    finally:
        m.cleanup()
        table, fails = m.table()
        print("\n" + table + "\n" + rev, flush=True)
        if args.evidence:
            Path(args.evidence).write_text(f"two_consumer_matrix {rev}\n\n" + table + "\n\n" + json.dumps(m.rows, indent=1) + "\n")
        if args.keep:
            print(f"kept {root}")
        else:
            shutil.rmtree(root, ignore_errors=True)
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
