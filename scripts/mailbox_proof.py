#!/usr/bin/env python3
"""Isolated mailbox proof against the compiled binary (CW-20261218-0056/0057).

  mailbox_proof.py [--evidence FILE]

Runs the real `tether serve` (auth off, agents outlive the host) with ops_actor (a fake warden CLI:
`actor hold` writes a token naming its sub) and the mailbox module, against an in-process fake
Messaging (whoami, messages, the alerts SSE stream; endpoints bound per instance by the script, as
the provider would) and the fake ACP agent. Nothing outside a temp directory and loopback ports.

  M1  per-instance readiness: inbox and wake proven, messaging_address, runtime_ready
  M2  a misbound endpoint (not <seat>.<handle>@) is never ready: endpoint_not_instance
  M3  the agent's environment has token paths and its session, never a parent credential
  M4  a request wakes exactly its instance: a completed mbx turn there, none on the sibling
  M5  ordinary mail batches into one wake
  M6  mail read before the wake spends no turn; the instance's own send never wakes it
  M7  host restart: mail sent while the host is down wakes the instance after reattach
  M8  close: pending ids stay readable, the pump stops, the credential family is revoked
  Z1  every process this run started is gone
"""
import argparse
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import shutil
import tempfile
import threading
import time
import uuid
from http import client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

REPO = Path(__file__).resolve().parents[1]
STRIP = ("SUBSTRATE_CONFIG", "XDG_RUNTIME_DIR", "OPS_TOKEN_FILE", "MESSAGING_TOKEN_FILE", "MESSAGING_SESSION", "MESSAGING_URL",
         "FLEET_PARENT_FILE", "MCP_GATEWAY_TOKEN_FILE")


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


# ------------------------------------------------------------------ fake Messaging

class Mail:
    def __init__(self):
        self.lock = threading.Condition()
        self.bind = {}  # principal -> address
        self.msgs = {}  # id -> message
        self.events = []  # (seq, message id)
        self.calls = []

    def principal(self, h):
        auth = h.headers.get("Authorization", "")
        tok = auth.removeprefix("Bearer ").strip()
        parts = tok.split("|")
        return parts[1] if len(parts) == 3 and parts[2] == "messaging" else None

    def send(self, mid, frm, to, to_session="", kind=""):
        with self.lock:
            self.msgs[mid] = {"id": mid, "from": frm, "to": to, "to_session": to_session, "status": "queued", "kind": kind, "text": "BODY-" + mid}
            self.events.append((len(self.events) + 1, mid))
            self.lock.notify_all()

    def read(self, mid):
        with self.lock:
            self.msgs[mid]["status"] = "delivered"


def mail_handler(m):
    class H(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *a):
            pass

        def reply(self, code, obj):
            b = json.dumps(obj).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(b)))
            self.end_headers()
            self.wfile.write(b)

        def do_GET(self):
            sub = m.principal(self)
            with m.lock:
                m.calls.append((self.path, sub))
                addr = m.bind.get(sub)
            if sub is None or addr is None:
                return self.reply(403, {"code": "forbidden", "message": "no endpoint for principal"})
            path, _, query = self.path.partition("?")
            if path == "/v1/whoami":
                return self.reply(200, {"Kind": "endpoint", "Address": addr, "Principal": sub})
            if path.startswith("/v1/messages/"):
                with m.lock:
                    msg = m.msgs.get(path.rsplit("/", 1)[1])
                if not msg or msg["to"] != addr:
                    return self.reply(404, {"code": "not_found"})
                return self.reply(200, msg)
            if path == "/v1/messages":
                st = dict(kv.split("=", 1) for kv in query.split("&") if "=" in kv).get("status")
                with m.lock:
                    out = [x for x in m.msgs.values() if x["to"] == addr and x["status"] == st]
                return self.reply(200, {"messages": out})
            if path == "/v1/alerts":
                last = int(self.headers.get("Last-Event-ID") or 0)
                if not self.headers.get("Last-Event-ID"):
                    with m.lock:
                        last = len(m.events)
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                try:
                    self.wfile.write(b"event: ready\ndata: {}\n\n")
                    self.wfile.flush()
                    while True:
                        with m.lock:
                            todo = [(s, m.msgs[i]) for s, i in m.events if s > last and m.msgs[i]["to"] == addr]
                            if not todo:
                                m.lock.wait(1.0)
                                todo = [(s, m.msgs[i]) for s, i in m.events if s > last and m.msgs[i]["to"] == addr]
                        if not todo:
                            self.wfile.write(b": ping\n\n")
                        for s, msg in todo:
                            frame = {"id": msg["id"], "from": msg["from"], "to": msg["to"], "text": msg["text"], "ref": ""}
                            self.wfile.write(f"id: {s}\nevent: alert\ndata: {json.dumps(frame)}\n\n".encode())
                            last = s
                        self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError):
                    return
            return self.reply(404, {"code": "not_found"})
    return H


# ------------------------------------------------------------------ proof

class Proof:
    def __init__(self, root):
        self.root = root
        self.rows = []
        self.marker = "mailbox-proof-" + uuid.uuid4().hex[:8]
        self.port = free_port()
        self.mail = Mail()
        self.mail_srv = ThreadingHTTPServer(("127.0.0.1", 0), mail_handler(self.mail))
        self.mail_srv.daemon_threads = True
        threading.Thread(target=self.mail_srv.serve_forever, daemon=True).start()
        self.mail_url = f"http://127.0.0.1:{self.mail_srv.server_address[1]}"
        self.host = None

    def check(self, cid, what, ok, evidence=""):
        self.rows.append({"id": cid, "what": what, "status": "PASS" if ok else "FAIL", "evidence": evidence})
        print(("PASS " if ok else "FAIL ") + cid + " " + what + ("" if ok else f" ({evidence})"), flush=True)
        return ok

    def call(self, method, path, body=None):
        c = client.HTTPConnection("127.0.0.1", self.port, timeout=30)
        c.request(method, path, json.dumps(body) if body is not None else None,
                  {"Content-Type": "application/json", "Origin": f"http://127.0.0.1:{self.port}", "X-Requested-With": "XMLHttpRequest"})
        r = c.getresponse()
        raw = r.read()
        c.close()
        try:
            return r.status, json.loads(raw) if raw.strip() else {}
        except ValueError:
            return r.status, {"raw": raw[:200].decode(errors="replace")}

    def wait(self, cond, secs=15):
        end = time.monotonic() + secs
        while time.monotonic() < end:
            v = cond()
            if v:
                return v
            time.sleep(0.1)
        return cond()

    def build(self):
        self.tether, self.fake = self.root / "tether", self.root / "fake-acp"
        subprocess.run(["go", "build", "-o", self.tether, "./cmd/tether"], cwd=REPO, check=True)
        subprocess.run(["go", "test", "-c", "-o", self.fake, "./internal/host"], cwd=REPO, check=True)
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
        # Unix socket paths are limited to 107 bytes, and CI's TMPDIR is long (runner temp on disk): the
        # shims get their own short directory under /tmp, removed in cleanup(). Nothing else goes there.
        self.shims = Path(tempfile.mkdtemp(prefix="tms", dir="/tmp"))
        self.config = self.root / "tether.json"
        self.config.write_text(json.dumps({
            "tether": {"boot_root": str(self.root / "boot"), "root": str(self.root / "data"), "owner": "operator",
                       "shim_dir": str(self.shims), "agents_outlive_host": True,
                       "adapters": {"claude": [str(self.fake), "-test.run=^$"]}},
            "ops_actor": {"warden_cmd": str(warden), "warden_url": "https://warden.invalid", "agent_credential": str(cred),
                          "agent_sub": "agent:tether/proof", "state_root": str(self.root / "actors"),
                          "messaging": {"scopes": "messaging.agent,messaging.read", "url": self.mail_url}},
            "mailbox": {"state_dir": str(self.root / "mailbox"), "batch_seconds": 1},
            "database": {"sqlite": {"path": str(self.root / "identity.db")},
                         "stores": {"chat": {"driver": "sqlite", "sqlite": {"path": str(self.root / "data" / "data" / "chat.db")}}}},
            "httphost": {"addr": f"127.0.0.1:{self.port}"},
            "identity": {"key_file": str(self.root / "identity-signing.key")},
            "auth": {"mode": "off"},
        }))

    def start_host(self):
        env = {k: v for k, v in os.environ.items() if k not in STRIP and not k.startswith("TETHER_")}
        env["SUBSTRATE_CONFIG"], env["MAILBOX_PROOF_RUN"] = str(self.config), self.marker
        log = (self.root / "host.log").open("ab")
        self.host = subprocess.Popen([str(self.tether), "serve"], cwd=self.root, stdout=log, stderr=log, env=env, start_new_session=True)
        log.close()
        if not self.wait(lambda: self.call("GET", "/healthz")[0] == 200 if self._up() else False, 20):
            raise RuntimeError("tether did not start; see host.log")

    def _up(self):
        try:
            socket.create_connection(("127.0.0.1", self.port), 0.2).close()
            return True
        except OSError:
            return False

    def stop_host(self):
        if self.host and self.host.poll() is None:
            self.host.send_signal(signal.SIGTERM)
            try:
                self.host.wait(20)
            except subprocess.TimeoutExpired:
                self.host.kill()
                self.host.wait()

    def launch(self, handle):
        code, r = self.call("POST", "/launch/v1/sessions", {"runtime": {"adapter": "claude", "label": "worker", "env": {"SEATHOST_FAKE_ACP": "1"}},
                                                            "context": {"instance_handle": handle, "capabilities": "inbox,wake,read"}, "start": False})
        assert code in (200, 201), (code, r)
        return r["id"]

    def turn(self, sid, tid):
        code, r = self.call("GET", f"/launch/v1/sessions/{sid}/turns/{tid}")
        return r.get("state") if code == 200 else None

    def run(self):
        self.build()
        self.start_host()
        ids = {h: self.launch(h) for h in ("a1", "b2", "c3")}
        seat = self.call("GET", f"/launch/v1/sessions/{ids['a1']}")[1].get("seat", "worker")
        p = {h: f"session:tether/{seat}/{sid}" for h, sid in ids.items()}
        addr = {"a1": f"{seat}.a1@agent-system", "b2": f"{seat}.b2@agent-system"}
        with self.mail.lock:  # the provider binds each instance's own endpoint; c3 is misbound to the seat's name
            self.mail.bind[p["a1"]], self.mail.bind[p["b2"]], self.mail.bind[p["c3"]] = addr["a1"], addr["b2"], f"{seat}@agent-system"
        for sid in ids.values():
            code, r = self.call("POST", f"/launch/v1/sessions/{sid}/start", {})
            assert code in (200, 202), (code, r)

        def ready(h):
            return self.call("GET", f"/launch/v1/sessions/{ids[h]}/readiness")[1]
        ra = self.wait(lambda: (lambda v: v if v.get("runtime_ready") else None)(ready("a1")))
        rb = self.wait(lambda: (lambda v: v if v.get("runtime_ready") else None)(ready("b2")))
        ok = bool(ra and rb) and ra["messaging_address"] == addr["a1"] and rb["messaging_address"] == addr["b2"] and \
            ra["capabilities"]["inbox"]["ok"] is True and ra["capabilities"]["wake"]["ok"] is True and ra["capabilities"]["read"]["owner"] == "ops"
        self.check("M1", "per-instance readiness proven (inbox, wake, address, runtime_ready)", ok, json.dumps([ra, rb])[:600])
        rc = self.wait(lambda: (lambda v: v if "endpoint_not_instance" in json.dumps(v) else None)(ready("c3")), 10) or ready("c3")
        self.check("M2", "a misbound (seat-named) endpoint is never instance-ready", rc.get("runtime_ready") is False and "endpoint_not_instance" in json.dumps(rc), json.dumps(rc)[:400])

        # The agent process (a shim's child when agents outlive the host): found by its session id.
        def agent_env():
            want = f"TETHER_SESSION_ID={ids['a1']}".encode()
            for pid in (int(x) for x in os.listdir("/proc") if x.isdigit()):
                try:
                    raw = Path(f"/proc/{pid}/environ").read_bytes()
                except OSError:
                    continue
                if want in raw.split(b"\0") and b"SEATHOST_FAKE_ACP=1" in raw.split(b"\0"):
                    return dict(kv.decode(errors="replace").partition("=")[::2] for kv in raw.split(b"\0") if b"=" in kv)
            return None
        env = self.wait(agent_env, 10) or {}
        leaked = [k for k, v in env.items() if "parent-secret" in v or "launcher-parent" in v or k.endswith("PARENT_FILE")]
        ok = env.get("MESSAGING_SESSION") == ids["a1"] and env.get("MESSAGING_TOKEN_FILE", "").endswith("/out/messaging.token") and \
            env.get("MESSAGING_URL") == self.mail_url and env.get("TETHER_INSTANCE_HANDLE") == "a1" and not leaked
        self.check("M3", "agent env: token paths, its session and handle; no parent credential", ok,
                   json.dumps({k: env.get(k) for k in ("MESSAGING_SESSION", "MESSAGING_TOKEN_FILE", "TETHER_INSTANCE_HANDLE")} | {"leaked": leaked}))

        self.mail.send("msg_r1", "pm@agent-system", addr["a1"], kind="request")
        done = self.wait(lambda: self.turn(ids["a1"], "mbx-msg_r1-0") == "completed", 20)
        self.check("M4", "a request wakes exactly its instance (completed mbx turn on a1, none on b2)",
                   bool(done) and self.turn(ids["b2"], "mbx-msg_r1-0") is None, f"a1={self.turn(ids['a1'], 'mbx-msg_r1-0')} b2={self.turn(ids['b2'], 'mbx-msg_r1-0')}")

        self.mail.send("msg_o1", "lead@agent-system", addr["b2"])
        self.mail.send("msg_o2", "pm@agent-system", addr["b2"])
        done = self.wait(lambda: self.turn(ids["b2"], "mbx-msg_o1-0") == "completed", 20)
        self.check("M5", "ordinary mail batches into one wake", bool(done) and self.turn(ids["b2"], "mbx-msg_o2-0") is None,
                   f"o1={self.turn(ids['b2'], 'mbx-msg_o1-0')} o2={self.turn(ids['b2'], 'mbx-msg_o2-0')}")

        self.mail.send("msg_m1", "pm@agent-system", addr["a1"])
        self.mail.read("msg_m1")  # the agent's own messaging_inbox took it before the batch window ended
        self.mail.send("msg_e1", addr["a1"], addr["a1"], kind="request")  # its own send
        time.sleep(3)
        self.check("M6", "mail read before the wake and the instance's own send spend no turn",
                   self.turn(ids["a1"], "mbx-msg_m1-0") is None and self.turn(ids["a1"], "mbx-msg_e1-0") is None,
                   f"m1={self.turn(ids['a1'], 'mbx-msg_m1-0')} e1={self.turn(ids['a1'], 'mbx-msg_e1-0')}")

        self.stop_host()
        self.mail.send("msg_d1", "pm@agent-system", addr["a1"], kind="request")  # while the host is down
        self.start_host()
        done = self.wait(lambda: self.turn(ids["a1"], "mbx-msg_d1-0") == "completed", 60)
        self.check("M7", "after a host restart, mail sent while it was down wakes the instance", bool(done),
                   f"turn={self.turn(ids['a1'], 'mbx-msg_d1-0')}")

        # b2 has a pending request it cannot take (its queue is paused by a stop) when it closes.
        self.call("POST", f"/launch/v1/sessions/{ids['b2']}/stop", {})
        self.wait(lambda: not self.call("GET", f"/launch/v1/sessions/{ids['b2']}")[1].get("pid"), 10)
        self.mail.send("msg_p1", "pm@agent-system", addr["b2"], kind="request")
        self.call("POST", f"/launch/v1/sessions/{ids['b2']}/wake", {})
        self.call("POST", f"/launch/v1/sessions/{ids['b2']}/stop", {})
        for sid in ids.values():
            self.call("DELETE", f"/launch/v1/sessions/{sid}")
        rb = self.wait(lambda: (lambda v: v if v.get("mailbox", {}).get("pump_running") is False else None)(ready("b2")), 10) or ready("b2")
        revoked = self.wait(lambda: "actor revoke" in self.calls.read_text() if self.calls.exists() else False, 15)
        ok = rb.get("mailbox", {}).get("pump_running") is False and isinstance(rb.get("mailbox", {}).get("pending_ids"), list) and bool(revoked)
        self.check("M8", "close: pump stopped, pending ids readable, credential family revoked", ok,
                   json.dumps(rb.get("mailbox")) + f" revoked={bool(revoked)}")
        self.evidence = {"ids": ids, "addresses": addr, "readiness_a1": ra, "readiness_c3": rc, "mailbox_b2_after_close": rb.get("mailbox"),
                         "env_a1": {k: env.get(k) for k in ("MESSAGING_SESSION", "MESSAGING_TOKEN_FILE", "MESSAGING_URL", "TETHER_INSTANCE_HANDLE", "OPS_TOKEN_FILE")}}

    def cleanup(self):
        self.stop_host()
        left = []
        for pid in (int(x) for x in os.listdir("/proc") if x.isdigit()):
            try:
                if self.marker.encode() in Path(f"/proc/{pid}/environ").read_bytes():
                    left.append(pid)
            except OSError:
                pass
        deadline = time.monotonic() + 10
        while left and time.monotonic() < deadline:
            time.sleep(0.2)
            left = [p for p in left if Path(f"/proc/{p}").exists()]
        self.check("Z1", "every process this run started is gone", not left, f"left {left}")
        for p in left:
            try:
                os.kill(p, signal.SIGKILL)
            except OSError:
                pass
        self.mail_srv.shutdown()
        shutil.rmtree(self.shims, ignore_errors=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--evidence")
    a = ap.parse_args()
    with tempfile.TemporaryDirectory(prefix="tether-mailbox-") as d:
        pr = Proof(Path(d))
        try:
            pr.run()
        except Exception as e:  # noqa: BLE001 - report and clean up
            pr.check("X", "proof aborted", False, repr(e))
            print((Path(d) / "host.log").read_text()[-3000:] if (Path(d) / "host.log").exists() else "", file=sys.stderr)
        finally:
            pr.cleanup()
        failed = [r for r in pr.rows if r["status"] == "FAIL"]
        print(f"\n{len(pr.rows) - len(failed)} passed, {len(failed)} failed", flush=True)
        if a.evidence:
            Path(a.evidence).write_text(json.dumps({"rows": pr.rows, "evidence": getattr(pr, "evidence", {})}, indent=2))
        return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
