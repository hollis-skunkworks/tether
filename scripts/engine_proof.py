#!/usr/bin/env python3
"""Standalone engine proof: the Tether v2 session engine end to end, against the compiled binary.

  engine_proof.py [--evidence FILE]

The design's first proof ("Standalone engine"): launch without Ops, Fleet, Registry, external
identity, admission, shared events or a prepared directory; exercise the ACP and terminal shims,
host restart, wake, nudge, checkpoint, interrupt, resume and shutdown; verify that unsupported
operations are explicit. Tether runs with auth mode off, no Ops/Registry/Fleet/events relay
config, agents_outlive_host true (so the shims are used), adapters `claude` (the fake ACP agent,
the host test binary with SEATHOST_FAKE_ACP=1) and `term` (a /bin/sh terminal program). Every
check goes through /launch/v1:

  E1  standalone launch: id, cwd, isolated workspace, protection, controls, launch_state
  E2  independent instances: distinct ids, cwds and HOME; a file in one cwd is absent from the other
  E3  idempotent launch: replay, launch_conflict on changed input, closed replay after DELETE
  E4  send/nudge/turn states: completed turn, duplicate answer, queued nudge with a turn_id
  E5  interrupt: wrong run_id is 409 no_active_run; the right one cancels the turn
  E6  checkpoint: captured/missing lists and an id; listed by GET checkpoints
  E7  host restart: the session reattaches with the same incarnation; the events cursor continues
  E8  stop/wake/restart/shutdown and incarnation guards
  E9  recovery: SIGKILL host reattach; lost shim socket -> unreachable, recovery_required, takeover
  E10 crash mid-turn: uncertain turn, reconcile not_run once
  E11 terminal transport: explicit unsupported operations, stop
  E12 explicit unsupported on ACP (resize)
  E13 no idle refusal; a configured max_live_processes refuses with 429 admission_refused
  Z1/Z2 every process the run started is gone at the end

Prints PASS/FAIL lines and a summary; exits 1 on any FAIL. Processes are tracked by PID and start
time (this process is a child subreaper, so the setsid shims stay its descendants) and by a
per-run marker variable in their environment; nothing is matched by name.
"""
import argparse
import ctypes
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
import traceback
import uuid
from http import client

REPO = Path(__file__).resolve().parents[1]
STRIP_ENV = ("TETHER_SESSION_ID", "TETHER_LAUNCH_ID", "TETHER_WORKSTREAM_ID", "TETHER_CORRELATION_ID",
             "TETHER_JOB", "OPS_TOKEN_FILE", "OPS_TOKEN_STATUS_FILE", "SUBSTRATE_CONFIG", "XDG_RUNTIME_DIR")
WRONG_INCARNATION = "2001-01-01T00:00:00Z"


# ---------------------------------------------------------------- processes

def proc_stat(pid):
    """(ppid, state, starttime) of a process, or None when it is gone."""
    try:
        raw = Path(f"/proc/{pid}/stat").read_text()
    except OSError:
        return None
    rest = raw[raw.rindex(")") + 2:].split()
    return int(rest[1]), rest[0], int(rest[19])


def all_pids():
    return [int(p) for p in os.listdir("/proc") if p.isdigit()]


def proc_environ(pid):
    try:
        raw = Path(f"/proc/{pid}/environ").read_bytes()
    except OSError:
        return {}
    out = {}
    for kv in raw.split(b"\0"):
        k, sep, v = kv.partition(b"=")
        if sep:
            out[k.decode(errors="replace")] = v.decode(errors="replace")
    return out


def proc_cmdline(pid):
    try:
        return [a.decode(errors="replace") for a in Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0") if a]
    except OSError:
        return []


class Procs:
    """Every process this run started: recorded by PID and start time."""

    def __init__(self, marker):
        self.marker = marker
        self.me = os.getpid()
        self.recorded = {}  # pid -> starttime
        self.popen = set()  # host PIDs that subprocess.Popen reaps itself
        self.subreaper = False
        self._stop = threading.Event()

    def become_subreaper(self):
        try:
            libc = ctypes.CDLL(None, use_errno=True)
            self.subreaper = libc.prctl(36, 1, 0, 0, 0) == 0  # PR_SET_CHILD_SUBREAPER
        except (OSError, AttributeError):
            self.subreaper = False
        threading.Thread(target=self._reap_loop, daemon=True).start()

    def _reap_loop(self):
        while not self._stop.is_set():
            self.reap()
            time.sleep(0.05)

    def reap(self):
        """Wait for orphans that were re-parented to this process and have exited."""
        for pid in all_pids():
            st = proc_stat(pid)
            if st and st[0] == self.me and st[1] == "Z" and pid not in self.popen:
                try:
                    os.waitpid(pid, os.WNOHANG)
                except ChildProcessError:
                    pass

    def descendants(self):
        parent = {}
        for pid in all_pids():
            st = proc_stat(pid)
            if st:
                parent[pid] = st[0]
        out, frontier = set(), {self.me}
        while frontier:
            nxt = {p for p, pp in parent.items() if pp in frontier and p not in out}
            out |= nxt
            frontier = nxt
        return out

    def marked(self):
        """Live processes carrying this run's marker in their environment."""
        return {p for p in all_pids() if p != self.me and proc_environ(p).get("ENGINE_PROOF_RUN") == self.marker}

    def snapshot(self):
        for pid in self.descendants() | self.marked():
            st = proc_stat(pid)
            if st and st[1] != "Z":
                self.recorded.setdefault(pid, st[2])

    def alive(self, pid, start=None):
        st = proc_stat(pid)
        if not st or st[1] == "Z":
            return False
        return start is None or st[2] == start

    def still_running(self):
        return sorted(p for p, s in self.recorded.items() if self.alive(p, s))

    def find(self, session, role):
        """The agent ("agent") or shim ("shim") process of a session, by its environment."""
        for pid in sorted(self.marked()):
            env = proc_environ(pid)
            if env.get("TETHER_SESSION_ID") != session:
                continue
            cmd = proc_cmdline(pid)
            is_shim = "-socket" in cmd
            st = proc_stat(pid)
            if (role == "shim") == is_shim and st and st[1] != "Z":
                self.recorded.setdefault(pid, st[2])
                return pid, env
        return None, {}

    def kill_leftovers(self):
        """Last resort: SIGKILL what is still running (its process group when it leads one)."""
        killed = self.still_running()
        for pid in killed:
            try:
                if os.getpgid(pid) == pid:
                    os.killpg(pid, signal.SIGKILL)
                os.kill(pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
        return killed

    def stop(self):
        self._stop.set()


# ---------------------------------------------------------------- host

class Host:
    def __init__(self, root, tether, fake, procs, port):
        self.root, self.tether, self.fake, self.procs, self.port = root, tether, fake, procs, port
        self.config = root / "tether.json"
        self.process = None
        self.starts = 0
        self.env = {k: v for k, v in os.environ.items() if k not in STRIP_ENV and not k.startswith("TETHER_")}
        self.env["SUBSTRATE_CONFIG"] = str(self.config)
        self.env["ENGINE_PROOF_RUN"] = procs.marker

    def write_config(self, admission=None):
        tether = {
            "boot_root": str(self.root / "boot"),
            "root": str(self.root / "data"),
            "owner": "operator",
            "shim_dir": str(self.root / "shims"),
            "agents_outlive_host": True,
            "adapters": {
                "claude": [str(self.fake), "-test.run=^$"],
                "term": ["/bin/sh", "-c", "stty -echo; printf 'ready\\n'; while IFS= read -r input; do stty size; done"],
            },
        }
        if admission:
            tether["admission"] = admission
        self.config.write_text(json.dumps({
            "tether": tether,
            "database": {"sqlite": {"path": str(self.root / "identity.db")},
                         "stores": {"chat": {"driver": "sqlite", "sqlite": {"path": str(self.root / "data" / "data" / "chat.db")}}}},
            "httphost": {"addr": f"127.0.0.1:{self.port}"},
            # The identity module is always loaded and writes its own local signing key; with auth
            # off nothing is issued or checked (no users, keys or JWKS).
            "identity": {"key_file": str(self.root / "identity-signing.key")},
            "auth": {"mode": "off"},
        }))

    def start(self, admission=None):
        self.write_config(admission)
        self.starts += 1
        log = (self.root / "host.log").open("ab")
        log.write(f"\n===== host start {self.starts} admission={admission} =====\n".encode())
        log.flush()
        self.process = subprocess.Popen([str(self.tether), "serve"], cwd=self.root, stdout=log, stderr=log, env=self.env,
                                        start_new_session=True)
        log.close()
        self.procs.popen.add(self.process.pid)
        self.procs.recorded[self.process.pid] = proc_stat(self.process.pid)[2]
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise RuntimeError(f"tether exited {self.process.returncode} at start; see host.log")
            try:
                c = client.HTTPConnection("127.0.0.1", self.port, timeout=2)
                c.request("GET", "/healthz")
                if c.getresponse().status == 200:
                    c.close()
                    return
                c.close()
            except OSError:
                pass
            time.sleep(0.05)
        raise RuntimeError("tether did not become ready")

    def signal(self, sig, timeout=20):
        """Send sig to the host process (not its group: the shims are their own groups) and wait."""
        p = self.process
        if p is None or p.poll() is not None:
            return p.returncode if p else None
        p.send_signal(sig)
        try:
            code = p.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            p.kill()
            code = p.wait()
        self.procs.popen.discard(p.pid)
        self.process = None
        return code

    def running(self):
        return self.process is not None and self.process.poll() is None


# ---------------------------------------------------------------- proof

class Failed(Exception):
    pass


class Proof:
    def __init__(self, root, evidence_path):
        self.root, self.evidence_path = root, evidence_path
        self.rows, self.transcript = [], []
        self.section = "setup"
        self.sessions, self.terminals = [], []
        self.ev = {}

    # -- reporting
    def check(self, cid, what, ok, evidence=""):
        status = "PASS" if ok else "FAIL"
        self.rows.append({"id": cid, "what": what, "status": status, "evidence": evidence if not ok else ""})
        print(f"{status} {cid} {what}" + ("" if ok else f" ({evidence})"), flush=True)
        return ok

    def require(self, cid, what, ok, evidence=""):
        if not self.check(cid, what, ok, evidence):
            raise Failed(f"{cid} {what}")

    # -- HTTP
    def call(self, method, path, body=None, timeout=40):
        c = client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)
        headers = {"Content-Type": "application/json", "Origin": f"http://127.0.0.1:{self.port}",
                   "X-Requested-With": "XMLHttpRequest", "Accept": "application/json"}
        try:
            c.request(method, "/launch/v1" + path, json.dumps(body) if body is not None else None, headers)
            r = c.getresponse()
            raw = r.read()
            try:
                data = json.loads(raw) if raw.strip() else {}
            except ValueError:
                data = {"raw": raw.decode(errors="replace")[:500]}
            self.transcript.append({"section": self.section, "at": round(time.monotonic() - self.t0, 3), "method": method,
                                    "path": "/launch/v1" + path, "body": body, "status": r.status, "response": data})
            return r.status, data
        finally:
            c.close()

    def receipt(self, sid):
        """The full receipt of an ACP session. GET /sessions/{id} is the redacted launcher view (no
        incarnation or recovery), so this reads the receipt from an idempotent control: PUT hold
        false on a session that is not held changes nothing and answers with the receipt."""
        return self.call("PUT", f"/sessions/{sid}/hold", {"hold": False})

    def launch(self, body):
        code, r = self.call("POST", "/sessions", body)
        if code == 200 and r.get("id"):
            (self.terminals if r.get("transport") == "terminal" else self.sessions).append(r["id"])
        return code, r

    def acp(self, label="worker", launch_id=None):
        body = {"runtime": {"adapter": "claude", "label": label, "env": {"SEATHOST_FAKE_ACP": "1"}}}
        if launch_id:
            body["launch_id"] = launch_id
        return self.launch(body)

    def wait(self, fn, ok, timeout=15, interval=0.1):
        deadline = time.monotonic() + timeout
        last = fn()
        while not ok(last) and time.monotonic() < deadline:
            time.sleep(interval)
            last = fn()
        return last

    def turn(self, sid, tid, states, timeout=15):
        return self.wait(lambda: self.call("GET", f"/sessions/{sid}/turns/{tid}"),
                         lambda r: r[0] == 200 and r[1].get("state") in states, timeout)

    def events_cursor(self):
        code, r = self.call("GET", "/events?after=0&limit=1000")
        evs = r.get("events", [])
        return code, {"next": r.get("next"), "epoch": r.get("epoch"), "missed": r.get("missed"),
                      "max_seq": max((e.get("seq", 0) for e in evs), default=0), "count": len(evs)}

    def restart_host(self, sig=signal.SIGTERM, admission=None):
        code = self.host.signal(sig)
        self.procs.snapshot()
        self.host.start(admission)
        return code

    # -- run
    def run(self):
        self.t0 = time.monotonic()
        self.marker = uuid.uuid4().hex
        self.procs = Procs(self.marker)
        tether, fake = self.root / "tether", self.root / "fake-acp"
        subprocess.run(["go", "build", "-o", str(tether), "./cmd/tether"], cwd=REPO, check=True)
        subprocess.run(["go", "test", "-c", "-o", str(fake), "./internal/host"], cwd=REPO, check=True)
        self.procs.become_subreaper()
        before = {"descendants": sorted(self.procs.descendants()), "marked": sorted(self.procs.marked())}
        print(f"processes before: descendants={before['descendants']} marked={before['marked']} subreaper={self.procs.subreaper}", flush=True)
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        (self.root / "boot").mkdir()
        self.host = Host(self.root, tether, fake, self.procs, self.port)
        self.host.start()
        self.procs.snapshot()
        for name in ["e1", "e2", "e3", "e4", "e5", "e6", "e12", "e7", "e8", "e9", "e10", "e11", "e13", "r1"]:
            self.section = name
            try:
                getattr(self, name)()
            except Failed:
                pass
            except Exception as e:  # a broken step fails its section, the run goes on
                self.check(name.upper(), "section completed", False, f"{type(e).__name__}: {e}; {traceback.format_exc(limit=2).splitlines()[-2].strip()}")
                if not self.host.running():
                    try:
                        self.host.start()
                    except Exception as e2:
                        self.check(name.upper(), "host restarted after a failed section", False, str(e2))
            self.procs.snapshot()
        self.section = "cleanup"
        after = self.cleanup()
        return before, after

    # E1
    def e1(self):
        code, r = self.acp()
        self.ev["A"] = r.get("id")
        ws = r.get("workspace") or {}
        prot = ws.get("protection")
        self.require("E1", "POST /sessions with a runtime and nothing else configured returns 200 and an id", code == 200 and bool(r.get("id")), f"HTTP {code} {r}")
        self.check("E1", "receipt carries cwd and an isolated workspace", bool(r.get("cwd")) and ws.get("isolated") is True, f"cwd={r.get('cwd')} workspace={ws}")
        self.check("E1", "receipt reports workspace protection (mechanism, enforced)", isinstance(prot, dict) and "mechanism" in prot and "enforced" in prot, f"protection={prot}")
        self.check("E1", "receipt carries controls and launch_state", isinstance(r.get("controls"), dict) and len(r["controls"]) > 0 and bool(r.get("launch_state")),
                   f"controls={r.get('controls')} launch_state={r.get('launch_state')}")
        self.check("E1", "the agent started (process_alive, started_at)", r.get("process_alive") is True and bool(r.get("started_at")), f"{ {k: r.get(k) for k in ('state', 'process_alive', 'started_at', 'last_status')} }")
        self.ev["A_receipt"] = r

    # E2
    def e2(self):
        a = self.ev["A_receipt"]
        code, b = self.acp()
        self.require("E2", "a second launch without launch_id succeeds", code == 200 and bool(b.get("id")), f"HTTP {code} {b}")
        self.ev["B"], self.ev["B_receipt"] = b["id"], b
        self.check("E2", "the two launches are different sessions with different cwds", a["id"] != b["id"] and a.get("cwd") != b.get("cwd"),
                   f"ids {a['id']} {b['id']} cwds {a.get('cwd')} {b.get('cwd')}")
        pa, ea = self.procs.find(a["id"], "agent")
        pb, eb = self.procs.find(b["id"], "agent")
        self.ev["A_agent"], self.ev["B_agent"] = pa, pb
        self.check("E2", "each agent runs with its own HOME (read from /proc/<pid>/environ)", bool(pa and pb and ea.get("HOME") and eb.get("HOME") and ea["HOME"] != eb["HOME"]),
                   f"pids {pa} {pb} HOME {ea.get('HOME')} {eb.get('HOME')}")
        self.check("E2", "each agent runs in its receipt's cwd", bool(pa and pb) and os.readlink(f"/proc/{pa}/cwd") == a.get("cwd") and os.readlink(f"/proc/{pb}/cwd") == b.get("cwd"),
                   f"proc cwds {pa and os.readlink(f'/proc/{pa}/cwd')} {pb and os.readlink(f'/proc/{pb}/cwd')}")
        probe = "engine-proof-" + uuid.uuid4().hex[:8]
        Path(a["cwd"], probe).write_text("only in A\n")
        self.check("E2", "a file written in one cwd is absent from the other", Path(a["cwd"], probe).exists() and not Path(b["cwd"], probe).exists(),
                   f"{probe} in B: {Path(b['cwd'], probe).exists()}")
        self.ev["E2_home"] = {"A": ea.get("HOME"), "B": eb.get("HOME")}

    # E3
    def e3(self):
        lid = "proof-" + uuid.uuid4().hex[:10]
        body = {"launch_id": lid, "runtime": {"adapter": "claude", "label": "idem", "env": {"SEATHOST_FAKE_ACP": "1"}}}
        code, first = self.launch(body)
        self.require("E3", "launch with a launch_id returns 200", code == 200 and bool(first.get("id")), f"HTTP {code} {first}")
        code, again = self.call("POST", "/sessions", body)
        self.check("E3", "the same launch_id and body replays the same session", code == 200 and again.get("id") == first["id"] and again.get("replayed") is True,
                   f"HTTP {code} id={again.get('id')} replayed={again.get('replayed')}")
        changed = json.loads(json.dumps(body))
        changed["runtime"]["label"] = "idem-changed"
        code, conflict = self.call("POST", "/sessions", changed)
        self.check("E3", "changed input under the same launch_id is 409 launch_conflict", code == 409 and conflict.get("code") == "launch_conflict", f"HTTP {code} {conflict}")
        code, _ = self.call("DELETE", f"/sessions/{first['id']}")
        self.check("E3", "DELETE closes the session (204)", code == 204, f"HTTP {code}")
        code, closed = self.call("POST", "/sessions", body)
        self.check("E3", "a retry after DELETE returns closed:true with the same id", code == 200 and closed.get("id") == first["id"] and closed.get("closed") is True,
                   f"HTTP {code} id={closed.get('id')} closed={closed.get('closed')} launch_state={closed.get('launch_state')}")

    # E4
    def e4(self):
        sid = self.ev["A"]
        crid = "proof-send-" + uuid.uuid4().hex[:8]
        code, r = self.call("POST", f"/sessions/{sid}/send", {"text": "hello", "client_request_id": crid})
        self.require("E4", "send with client_request_id is accepted (202) with its turn_id", code == 202 and r.get("turn_id") == crid, f"HTTP {code} {r}")
        code, t = self.turn(sid, crid, ("completed", "failed", "cancelled", "uncertain"))
        self.check("E4", "the turn reaches completed (GET /sessions/{id}/turns/{turn})", code == 200 and t.get("state") == "completed", f"HTTP {code} {t}")
        code, dup = self.call("POST", f"/sessions/{sid}/send", {"text": "hello", "client_request_id": crid})
        self.check("E4", "the duplicate send answers duplicate with the turn's state", code == 202 and dup.get("duplicate") is True and dup.get("turn_id") == crid,
                   f"HTTP {code} {dup}")
        # A nudge is queue-mode input with a receipt: behind a running turn it is queued; on an idle
        # session the queue drains at once (delivered). Both carry a turn_id and drain to completed.
        slow = "proof-slow-" + uuid.uuid4().hex[:8]
        code, r = self.call("POST", f"/sessions/{sid}/send", {"text": "slow work", "client_request_id": slow})
        self.require("E4", "send `slow` is accepted (keeps the agent busy ~1.5s)", code == 202, f"HTTP {code} {r}")
        code, n = self.call("POST", f"/sessions/{sid}/nudge", {"text": "a nudge"})
        self.check("E4", "nudge behind a running turn is queued with a turn_id", code == 202 and n.get("result") == "queued" and bool(n.get("turn_id")), f"HTTP {code} {n}")
        if n.get("turn_id"):
            code, t = self.call("GET", f"/sessions/{sid}/turns/{n['turn_id']}")
            self.check("E4", "the queued nudge's turn state is queued while the turn runs", t.get("state") == "queued", f"HTTP {code} {t}")
            code, t = self.turn(sid, n["turn_id"], ("completed", "failed", "cancelled", "uncertain"))
            self.check("E4", "the queued nudge drains to completed after the running turn", code == 200 and t.get("state") == "completed", f"HTTP {code} {t}")
        code, t = self.call("GET", f"/sessions/{sid}/turns/{slow}")
        self.check("E4", "the running turn completed too", t.get("state") == "completed", f"HTTP {code} {t}")
        code, n = self.call("POST", f"/sessions/{sid}/nudge", {"text": "an idle nudge"})
        self.check("E4", "nudge on an idle session is accepted with a turn_id (queued or delivered)", code == 202 and n.get("result") in ("queued", "delivered") and bool(n.get("turn_id")),
                   f"HTTP {code} {n}")
        if n.get("turn_id"):
            code, t = self.turn(sid, n["turn_id"], ("completed", "failed", "cancelled", "uncertain"))
            self.check("E4", "the idle nudge's turn reaches completed", code == 200 and t.get("state") == "completed", f"HTTP {code} {t}")

    # E5
    def e5(self):
        sid = self.ev["A"]
        crid = "proof-long-" + uuid.uuid4().hex[:8]
        code, r = self.call("POST", f"/sessions/{sid}/send", {"text": "long running", "client_request_id": crid})
        self.require("E5", "send `long` is accepted", code == 202, f"HTTP {code} {r}")
        code, v = self.wait(lambda: self.call("GET", f"/sessions/{sid}"), lambda x: bool(x[1].get("active_run")))
        run = v.get("active_run")
        self.require("E5", "GET /sessions/{id} shows the active_run", bool(run), f"HTTP {code} {v}")
        code, w = self.call("POST", f"/sessions/{sid}/interrupt", {"run_id": "run-not-this-one"})
        self.check("E5", "interrupt with a wrong run_id is 409 no_active_run", code == 409 and w.get("code") == "no_active_run", f"HTTP {code} {w}")
        code, t = self.call("GET", f"/sessions/{sid}/turns/{crid}")
        self.check("E5", "the turn still runs after the wrong interrupt", t.get("state") in ("dispatched", "acknowledged"), f"state={t.get('state')}")
        code, ok = self.call("POST", f"/sessions/{sid}/interrupt", {"run_id": run})
        self.check("E5", "interrupt with the active run_id is accepted", code == 200 and ok.get("result") == "cancel_requested" and ok.get("run_id") == run, f"HTTP {code} {ok}")
        code, t = self.turn(sid, crid, ("completed", "failed", "cancelled", "uncertain"))
        self.check("E5", "the interrupted turn ends cancelled", t.get("state") == "cancelled", f"HTTP {code} {t}")
        code, s = self.call("POST", f"/sessions/{sid}/start")  # interrupt pauses the queue; start resumes draining
        self.check("E5", "start resumes the paused queue (200)", code == 200, f"HTTP {code} {s}")

    # E6
    def e6(self):
        sid = self.ev["A"]
        code, r = self.call("POST", f"/sessions/{sid}/checkpoint", {"handoff": "engine proof handoff note"})
        ck = r.get("checkpoint") or {}
        self.require("E6", "POST checkpoint {handoff} returns 200 with a checkpoint id", code == 200 and bool(ck.get("id")), f"HTTP {code} {r}")
        # missing is omitted from the JSON when nothing is missing (omitempty): absent reads as none.
        self.check("E6", "the checkpoint reports what it captured and what is missing (absent: none)",
                   isinstance(ck.get("captured"), list) and len(ck["captured"]) > 0 and isinstance(ck.get("missing", []), list),
                   f"captured={ck.get('captured')} missing={ck.get('missing', '<absent>')}")
        self.ev["E6_missing_field"] = "present" if "missing" in ck else "absent (omitempty)"
        self.check("E6", "the checkpoint keeps the handoff", ck.get("handoff") == "engine proof handoff note", f"handoff={ck.get('handoff')}")
        code, lst = self.call("GET", f"/sessions/{sid}/checkpoints")
        self.check("E6", "GET checkpoints lists it", code == 200 and ck["id"] in [c.get("id") for c in lst.get("checkpoints", [])], f"HTTP {code} {lst}")
        self.ev["E6_checkpoint"] = ck

    # E12
    def e12(self):
        code, r = self.call("GET", f"/sessions/{self.ev['A']}/capabilities")
        c = r.get("controls", {})
        self.check("E12", "ACP capabilities mark resize unsupported, with a reason", code == 200 and r.get("transport") == "acp" and str(c.get("resize", "")).startswith("unsupported: "),
                   f"HTTP {code} resize={c.get('resize')}")
        self.check("E12", "ACP capabilities mark raw input unsupported", str(c.get("input_raw", "")).startswith("unsupported: "), f"input_raw={c.get('input_raw')}")

    # E7
    def e7(self):
        sid = self.ev["A"]
        code, before = self.receipt(sid)
        inc = before.get("incarnation")
        self.require("E7", "the receipt before the restart has an incarnation", code == 200 and bool(inc), f"HTTP {code} {before}")
        agent, _ = self.procs.find(sid, "agent")
        code, cur0 = self.events_cursor()
        self.require("E7", "GET /events answers with next and epoch before the restart", code == 200 and bool(cur0["epoch"]) and cur0["next"] is not None, f"HTTP {code} {cur0}")
        rc = self.restart_host(signal.SIGTERM)
        self.check("E7", "the host exits 0 on SIGTERM", rc == 0, f"exit {rc}")
        code, after = self.wait(lambda: self.receipt(sid), lambda x: x[1].get("process_alive") is True, timeout=10)
        self.check("E7", "after the restart the session reattaches (process_alive true)", code == 200 and after.get("process_alive") is True, f"HTTP {code} {after}")
        self.check("E7", "the same incarnation", after.get("incarnation") == inc, f"before {inc} after {after.get('incarnation')}")
        self.check("E7", "the same agent process (pid from /proc)", agent is not None and self.procs.alive(agent) and self.procs.find(sid, "agent")[0] == agent,
                   f"agent pid {agent} alive={agent and self.procs.alive(agent)}")
        code, cur1 = self.events_cursor()
        self.check("E7", "the events epoch is the same across the restart", code == 200 and cur1["epoch"] == cur0["epoch"], f"before {cur0} after {cur1}")
        self.check("E7", "the events cursor continues: next and seq do not reset", cur1["next"] >= cur0["next"] and cur1["max_seq"] >= cur0["max_seq"] and cur1["count"] >= cur0["count"],
                   f"before {cur0} after {cur1}")
        code, tail = self.call("GET", f"/events?after={cur0['next']}")
        self.check("E7", "reading after the pre-restart cursor reports no gap", code == 200 and tail.get("missed") is False and all(e.get("seq", 0) > cur0["next"] for e in tail.get("events", [])),
                   f"HTTP {code} missed={tail.get('missed')} seqs={[e.get('seq') for e in tail.get('events', [])]}")
        self.ev["E7"] = {"incarnation": inc, "cursor_before": cur0, "cursor_after": cur1}

    # E8
    def e8(self):
        sid = self.ev["B"]
        code, r = self.call("POST", f"/sessions/{sid}/stop")
        self.require("E8", "stop returns 200", code == 200, f"HTTP {code} {r}")
        code, v = self.call("GET", f"/sessions/{sid}")
        self.check("E8", "after stop process_alive is false", r.get("process_alive") is False and v.get("process_alive") is False, f"stop {r.get('process_alive')} GET {v.get('process_alive')} state={v.get('state')}")
        code, w = self.call("POST", f"/sessions/{sid}/wake")
        self.check("E8", "wake resumes it: result started", code == 200 and w.get("result") == "started", f"HTTP {code} {w}")
        code, w2 = self.wait(lambda: self.call("POST", f"/sessions/{sid}/wake"), lambda x: (x[1].get("session") or {}).get("process_alive") is True)
        self.check("E8", "a second wake: result already_running", code == 200 and w2.get("result") == "already_running", f"HTTP {code} result={w2.get('result')}")
        inc = (w2.get("session") or {}).get("incarnation")
        code, bad = self.call("POST", f"/sessions/{sid}/restart", {"expected_incarnation": WRONG_INCARNATION})
        self.check("E8", "restart with a wrong expected_incarnation is 409 incarnation_mismatch", code == 409 and bad.get("code") == "incarnation_mismatch", f"HTTP {code} {bad}")
        code, rs = self.call("POST", f"/sessions/{sid}/restart", {"expected_incarnation": inc})
        new = (rs.get("session") or {}).get("incarnation")
        self.check("E8", "restart with the right expected_incarnation gives a new incarnation", code == 200 and bool(new) and new != inc, f"HTTP {code} before {inc} after {new}")
        code, sd = self.call("POST", f"/sessions/{sid}/shutdown", {"grace_seconds": 2})
        code2, v = self.call("GET", f"/sessions/{sid}")
        self.check("E8", "shutdown {grace_seconds:2} leaves process_alive false", code == 200 and sd.get("process_alive") is False and v.get("process_alive") is False,
                   f"HTTP {code} shutdown alive={sd.get('process_alive')} GET alive={v.get('process_alive')}")
        agent = self.ev.get("B_agent")
        self.check("E8", "no agent process of the session remains (/proc)", self.procs.find(sid, "agent")[0] is None and self.procs.find(sid, "shim")[0] is None,
                   f"agent {self.procs.find(sid, 'agent')[0]} shim {self.procs.find(sid, 'shim')[0]} (first agent {agent})")

    # E9
    def e9(self):
        code, r = self.acp(label="recover")
        self.require("E9", "launch a session for recovery", code == 200 and r.get("process_alive") is True, f"HTTP {code} {r}")
        sid = self.ev["C"] = r["id"]
        shim, _ = self.procs.find(sid, "shim")
        agent, _ = self.procs.find(sid, "agent")
        rc = self.restart_host(signal.SIGKILL)
        self.check("E9", "SIGKILL the host; the shim and agent survive", rc == -signal.SIGKILL and shim and agent and self.procs.alive(shim) and self.procs.alive(agent),
                   f"exit {rc} shim {shim} agent {agent}")
        code, v = self.wait(lambda: self.receipt(sid), lambda x: x[1].get("process_alive") is True, timeout=10)
        self.check("E9", "after the SIGKILL restart the session reattaches (survivor)", code == 200 and v.get("process_alive") is True and self.procs.find(sid, "agent")[0] == agent,
                   f"HTTP {code} alive={v.get('process_alive')} recovery={v.get('recovery')}")
        rc = self.host.signal(signal.SIGTERM)
        sock = self.root / "shims" / f"{sid}.sock"
        existed = sock.exists()
        if existed:
            sock.unlink()
        self.check("E9", "SIGTERM the host and delete the session's shim socket", rc == 0 and existed, f"exit {rc} socket existed={existed} ({sock})")
        self.host.start()
        self.procs.snapshot()
        code, g = self.call("GET", f"/sessions/{sid}")
        self.check("E9", "GET /sessions/{id} shows recovery.state unreachable",
                   code == 200 and (g.get("recovery") or {}).get("state") == "unreachable",
                   f"HTTP {code} recovery={g.get('recovery', '<absent from the launcher view>')} state={g.get('state')}")
        self.check("E9", "GET /sessions/{id} shows process_alive true for the live, unreachable shim",
                   code == 200 and g.get("process_alive") is True, f"HTTP {code} process_alive={g.get('process_alive')} state={g.get('state')} (shim {shim} and agent {agent} alive in /proc)")
        code, rcp = self.receipt(sid)
        rec = rcp.get("recovery") or {}
        self.check("E9", "the receipt shows recovery unreachable, the process alive", code == 200 and rec.get("state") == "unreachable" and rec.get("process_alive") is True,
                   f"HTTP {code} recovery={rec} process_alive={rcp.get('process_alive')}")
        self.check("E9", "the shim and agent really are still alive (/proc)", self.procs.alive(shim) and self.procs.alive(agent), f"shim {shim} agent {agent}")
        code, s = self.call("POST", f"/sessions/{sid}/send", {"text": "hello?"})
        self.check("E9", "send is refused 409 recovery_required", code == 409 and s.get("code") == "recovery_required", f"HTTP {code} {s}")
        code, t = self.call("POST", f"/sessions/{sid}/recover", {"action": "takeover"})
        gone = self.wait(lambda: (self.procs.alive(shim), self.procs.alive(agent)), lambda x: not any(x), timeout=8)
        self.check("E9", "recover {action:takeover} returns 200 and kills the old shim and agent", code == 200 and not any(gone),
                   f"HTTP {code} {t if code != 200 else (t.get('recovery'))} shim alive={gone[0]} agent alive={gone[1]}")
        code, st = self.call("POST", f"/sessions/{sid}/start")
        code2, v = self.wait(lambda: self.call("GET", f"/sessions/{sid}"), lambda x: x[1].get("process_alive") is True, timeout=10)
        self.check("E9", "POST start works after the takeover", code == 200 and v.get("process_alive") is True and self.procs.find(sid, "agent")[0] not in (None, agent),
                   f"HTTP {code} {st if code != 200 else ''} alive={v.get('process_alive')} new agent {self.procs.find(sid, 'agent')[0]}")

    # E10
    def e10(self):
        code, r = self.acp(label="crash")
        self.require("E10", "launch a session for the crash", code == 200, f"HTTP {code} {r}")
        sid = r["id"]
        crid = "proof-die-" + uuid.uuid4().hex[:8]
        code, s = self.call("POST", f"/sessions/{sid}/send", {"text": "die-midturn", "client_request_id": crid})
        self.require("E10", "send die-midturn is accepted", code == 202, f"HTTP {code} {s}")
        code, t = self.turn(sid, crid, ("uncertain", "completed", "failed", "cancelled"))
        self.check("E10", "the turn becomes uncertain", t.get("state") == "uncertain", f"HTTP {code} {t}")
        code, rc = self.call("POST", f"/sessions/{sid}/turns/{crid}/reconcile", {"outcome": "not_run"})
        self.check("E10", "reconcile {outcome:not_run} works", code == 200 and rc.get("resolution") == "not_run", f"HTTP {code} {rc}")
        code, again = self.call("POST", f"/sessions/{sid}/turns/{crid}/reconcile", {"outcome": "not_run"})
        self.check("E10", "a second reconcile is 409", code == 409, f"HTTP {code} {again}")

    # E11
    def e11(self):
        code, r = self.launch({"runtime": {"adapter": "term", "transport": "terminal", "label": "tty"}})
        self.require("E11", "terminal launch returns 200 with transport terminal and controls", code == 200 and r.get("transport") == "terminal" and isinstance(r.get("controls"), dict),
                     f"HTTP {code} {r}")
        tid = r["id"]
        code, caps = self.call("GET", f"/sessions/{tid}/capabilities")
        c = caps.get("controls", {})
        bad = {op: c.get(op) for op in ("send", "checkpoint", "wake") if not str(c.get(op, "")).startswith("unsupported: ")}
        self.check("E11", "terminal capabilities mark send, checkpoint and wake as unsupported: <reason>", code == 200 and caps.get("transport") == "terminal" and not bad,
                   f"HTTP {code} not explicit: {bad}")
        code, ck = self.call("POST", f"/sessions/{tid}/checkpoint", {"handoff": "x"})
        self.check("E11", "POST checkpoint on a terminal is 409 code unsupported", code == 409 and ck.get("code") == "unsupported", f"HTTP {code} {ck}")
        code, sd = self.call("POST", f"/sessions/{tid}/send", {"text": "x"})
        self.check("E11", "POST send on a terminal is 409 code unsupported", code == 409 and sd.get("code") == "unsupported", f"HTTP {code} {sd}")
        shim, _ = self.procs.find(tid, "shim")
        code, st = self.call("POST", f"/sessions/{tid}/stop")
        gone = self.wait(lambda: shim is not None and self.procs.alive(shim), lambda a: not a, timeout=8)
        self.check("E11", "POST stop works and the terminal shim exits", code == 200 and shim is not None and not gone, f"HTTP {code} {st} shim {shim} alive={gone}")

    # E13
    def e13(self):
        codes = []
        for i in range(6):
            code, r = self.acp(label="many")
            codes.append((code, r.get("code"), r.get("process_alive")))
        self.check("E13", "6 launches with no admission config all succeed and start", all(c == 200 and a is True for c, _, a in codes), f"{codes}")
        code, lst = self.call("GET", "/sessions")
        live = sum(1 for s in lst.get("sessions", []) if s.get("process_alive"))
        self.require("E13", "GET /sessions counts the live sessions", code == 200 and live >= 6, f"HTTP {code} live={live}")
        self.restart_host(signal.SIGTERM, admission={"max_live_processes": live})
        code, lst2 = self.wait(lambda: self.call("GET", "/sessions"), lambda x: sum(1 for s in x[1].get("sessions", []) if s.get("process_alive")) == live, timeout=10)
        live2 = sum(1 for s in lst2.get("sessions", []) if s.get("process_alive"))
        self.check("E13", "every live session reattached under the limit", live2 == live, f"before {live} after {live2}")
        code, r = self.acp(label="over")
        self.check("E13", f"the next launch is 429 admission_refused naming the limit (max_live_processes {live})",
                   code == 429 and r.get("code") == "admission_refused" and f"max_live_processes {live}" in r.get("message", ""), f"HTTP {code} {r}")
        if r.get("session"):
            self.sessions.append(r["session"])

    # R1: receipts and views claim no shim path; check every response the run received.
    def r1(self):
        shims = str(self.root / "shims")
        hits = []

        def walk(v, where):
            if isinstance(v, dict):
                for k, x in v.items():
                    walk(x, where + "/" + k)
            elif isinstance(v, list):
                for x in v:
                    walk(x, where + "[]")
            elif isinstance(v, str) and (shims in v or v.endswith(".sock")):
                hits.append(where)

        for t in self.transcript:
            if t["section"] == "r1":
                continue
            before = len(hits)
            walk(t["response"], f"{t['method']} {t['path']} ->")
            if len(hits) > before:
                self.ev.setdefault("R1_examples", []).append({"request": f"{t['method']} {t['path']}", "response": t["response"]})
        self.check("R1", f"no launch API response ({len(self.transcript)} seen) carries a shim path", not hits, f"{len(hits)} hits, e.g. {sorted(set(hits))[:4]}")

    # cleanup
    def cleanup(self):
        problems = []
        try:
            if not self.host.running():
                self.host.start()
            for sid in self.sessions:
                code, v = self.call("GET", f"/sessions/{sid}")
                if code == 200 and v.get("process_alive"):
                    code, r = self.call("POST", f"/sessions/{sid}/stop")
                    if code != 200:
                        problems.append(f"stop {sid}: HTTP {code} {r}")
            for tid in self.terminals:
                if self.procs.find(tid, "shim")[0]:
                    self.call("POST", f"/sessions/{tid}/stop")
        except Exception as e:
            problems.append(f"API cleanup: {e}")
        self.procs.snapshot()
        rc = self.host.signal(signal.SIGTERM)
        if rc not in (0, None):
            problems.append(f"host exit {rc}")
        deadline = time.monotonic() + 5
        while self.procs.still_running() and time.monotonic() < deadline:
            time.sleep(0.1)
        left = self.procs.still_running()
        self.check("Z1", "stopping every session through the API and the host with SIGTERM leaves no process", not left and not problems,
                   f"still running {[(p, proc_cmdline(p)[:3]) for p in left]} problems {problems}")
        killed = self.procs.kill_leftovers() if left else []
        time.sleep(0.3)
        self.procs.reap()
        after = {"recorded": sorted(self.procs.recorded), "still_running": self.procs.still_running(),
                 "descendants": sorted(p for p in self.procs.descendants() if self.procs.alive(p)), "marked": sorted(self.procs.marked()), "force_killed": killed}
        self.check("Z2", f"every recorded PID ({len(self.procs.recorded)}) is gone; no descendant or marked process remains",
                   not after["still_running"] and not after["descendants"] and not after["marked"], f"{after}")
        self.procs.stop()
        return after

    def write_evidence(self, before, after, path):
        log = (self.root / "host.log").read_text(errors="replace") if (self.root / "host.log").exists() else ""
        commit = subprocess.run(["git", "rev-parse", "HEAD"], cwd=REPO, capture_output=True, text=True).stdout.strip()
        failed = [r for r in self.rows if r["status"] == "FAIL"]
        Path(path).write_text(json.dumps({
            "proof": "tether v2 standalone engine (engine_proof.py)", "commit": commit, "host": socket.gethostname(),
            "duration_seconds": round(time.monotonic() - self.t0, 1),
            "summary": {"pass": len(self.rows) - len(failed), "fail": len(failed)},
            "checks": self.rows, "facts": self.ev, "processes": {"before": before, "after": after},
            "transcript": self.transcript, "host_log_tail": log[-20000:],
        }, indent=1, default=str))


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--evidence", help="write a JSON evidence file here")
    ap.add_argument("--keep", action="store_true", help="keep the temp directory (host.log, data)")
    args = ap.parse_args()
    if not sys.platform.startswith("linux"):
        print("SKIP engine proof needs Linux (/proc, PR_SET_CHILD_SUBREAPER)")
        return 0
    temp = Path(tempfile.mkdtemp(prefix="tether-engine-", dir="/tmp"))
    proof = Proof(temp, args.evidence)
    before = after = None
    try:
        before, after = proof.run()
    except Exception as e:
        proof.check("--", "proof ran to the end", False, f"{type(e).__name__}: {e}")
        if getattr(proof, "host", None) is not None:
            try:
                after = proof.cleanup()
            except Exception as e2:
                proof.check("--", "cleanup after an aborted run", False, str(e2))
    finally:
        failed = [r for r in proof.rows if r["status"] == "FAIL"]
        print(f"\n{len(proof.rows) - len(failed)} passed, {len(failed)} failed" +
              (f" ({', '.join(sorted({r['id'] for r in failed}))})" if failed else "") +
              f" in {time.monotonic() - getattr(proof, 't0', time.monotonic()):.0f}s", flush=True)
        if args.evidence:
            proof.write_evidence(before, after, args.evidence)
            print(f"evidence: {args.evidence}")
        if args.keep or failed:
            print(f"kept: {temp}")
        else:
            shutil.rmtree(temp, ignore_errors=True)
    return 1 if [r for r in proof.rows if r["status"] == "FAIL"] else 0


if __name__ == "__main__":
    sys.exit(main())
