#!/usr/bin/env python3
"""Launch contract test: the launch and lifecycle API Ops calls, against any host URL.

  launch_contract.py --url http://127.0.0.1:8790/launch/v1 --token-file KEY --seat worker-engineer \
      [--other-token-file KEY2] [--busy-text long] [--mode tether|seat-host]

Plan: https://artifacts.nanite.cloud/a/project/agent-system/2026-12-16-s05-tether-v2-plan/latest/tether-v2-plan.md
(section 1, items 1 to 6, plus the router's presence and send-result needs from S04). Checks, each PASS, FAIL or SKIP:

  C1 seats        GET /seats lists the seat with caps and open sessions; no seat lock or directory
  C2 open         POST /seats/{seat}/sessions {launch_id, context} returns a session id and state
  C2b idempotent  the same launch_id again returns the same session (replayed)        [tether]
  C2c validation  a missing or malformed launch_id is refused with 400                 [tether]
  C3 send         a queued send is accepted (202)
  C3b no-open     a send to an unknown session is refused and opens nothing
  C3c busy        a non-queued send to a busy agent is 409 run_active (needs --busy-text)
  C7 presence     GET /sessions lists open sessions by seat/workstream/correlation with address fields,
                  observed_at and complete; no match is an authoritative empty list      [tether]
  C4 status       state, started_at and last_event_at present; no credential, shim path or retry key
  C5 close-own    another principal's close is 403, ?purge is refused, the owner's close is 204
  C5b relaunch    a retry of the closed launch_id returns that session, closed (no new one) [tether]
  C6 exit signal  the closed session's exited and closed events arrive, exited names the
                  incarnation that started, reason stop                                 [tether]

--mode seat-host runs the same script against the running Seat Host (baseline): checks marked
[tether] are SKIPped, and C4 reports credential leaks as FAIL (they are the known gap, plan section 1).
Exit status 1 when any check FAILs. The token is read from a file and never printed.
"""
import argparse, json, sys, time, urllib.error, urllib.parse, urllib.request, uuid

BANNED = ("token", "secret", "send_keys", "shim", "socket", "journal", "native_ref", "conversation_id", "password")


class Client:
    def __init__(self, base, token):
        self.base, self.token = base.rstrip("/"), token
        u = urllib.parse.urlparse(base)
        self.origin = f"{u.scheme}://{u.netloc}"

    def call(self, method, path, body=None, token=None):
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(self.base + path, data=data, method=method, headers={
            "Authorization": "Bearer " + (token or self.token), "Content-Type": "application/json",
            "Origin": self.origin, "X-Requested-With": "XMLHttpRequest", "Accept": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                raw = r.read()
                return r.status, (json.loads(raw) if raw.strip() else {})
        except urllib.error.HTTPError as e:
            raw = e.read()
            try:
                return e.code, json.loads(raw)
            except Exception:
                return e.code, {"raw": raw.decode(errors="replace")[:200]}


def scan_keys(obj, path=""):
    """Every key path whose name contains a banned word."""
    hits = []
    if isinstance(obj, dict):
        for k, v in obj.items():
            if any(b in k.lower() for b in BANNED):
                hits.append(path + "/" + k)
            hits += scan_keys(v, path + "/" + k)
    elif isinstance(obj, list):
        for v in obj:
            hits += scan_keys(v, path)
    return hits


class Report:
    def __init__(self):
        self.rows = []

    def add(self, cid, name, status, note=""):
        self.rows.append((cid, name, status, note))
        print(f"{status:4} {cid:4} {name}" + (f"  ({note})" if note else ""), flush=True)

    @property
    def failed(self):
        return any(s == "FAIL" for _, _, s, _ in self.rows)


def run(args):
    token = open(args.token_file).read().strip()
    other = open(args.other_token_file).read().strip() if args.other_token_file else None
    c, rep, v2 = Client(args.url, token), Report(), args.mode == "tether"

    def check(cid, name, ok, note="", only_v2=False):
        if only_v2 and not v2:
            rep.add(cid, name, "SKIP", "tether-only")
        else:
            rep.add(cid, name, "PASS" if ok else "FAIL", "" if ok else note)
        return ok

    # C1
    code, seats = c.call("GET", "/seats")
    row = next((s for s in seats.get("seats", []) if s.get("seat") == args.seat), None) if code == 200 else None
    caps = row is not None and isinstance(row.get("max_sessions"), int) and isinstance(row.get("sessions"), list)
    leaks = [k for k in scan_keys(seats) if any(w in k for w in ("lock", "/dir"))] if code == 200 else []
    check("C1", "seats list with caps and open sessions", code == 200 and caps, f"HTTP {code}, seat row {row and sorted(row)}")
    check("C1", "seats list carries no seat lock or directory", not leaks, f"leaks {leaks}", only_v2=True)
    if row is None:
        rep.add("--", "stopping: the seat is not launchable here", "FAIL", args.seat)
        return rep

    # C2
    launch_id = "contract-" + uuid.uuid4().hex[:12]
    ctx = {"workstream_id": "workstream:01CONTRACT", "correlation_id": "correlation:01CONTRACT"}
    body = {"launch_id": launch_id, "context": ctx} if v2 else {}
    code, st = c.call("POST", f"/seats/{args.seat}/sessions", body)
    sid = st.get("id")
    check("C2", "open returns a session id and state", code == 200 and bool(sid) and "state" in st, f"HTTP {code} {st}")
    if not sid:
        return rep
    created = [sid]
    try:
        if v2:
            check("C2", "open echoes launch_id and started_at once the agent started", st.get("launch_id") == launch_id and bool(st.get("started_at")), f"{st}")
            code2, again = c.call("POST", f"/seats/{args.seat}/sessions", body)
            check("C2b", "same launch_id returns the same session, replayed", code2 == 200 and again.get("id") == sid and again.get("replayed") is True, f"HTTP {code2} {again}")
            code3, _ = c.call("POST", f"/seats/{args.seat}/sessions", {"launch_id": "a b"})
            code4, _ = c.call("POST", f"/seats/{args.seat}/sessions", {})
            check("C2c", "missing or malformed launch_id is 400", code3 == 400 and code4 == 400, f"{code3} {code4}")
        else:
            for cid, name in (("C2b", "idempotent open"), ("C2c", "launch_id validation")):
                rep.add(cid, name, "SKIP", "tether-only")

        # C3
        code, sent = c.call("POST", f"/seats/{args.seat}/send", {"text": "contract check: reply ok", "session": sid, "queue": True, "client_request_id": "c-" + launch_id})
        check("C3", "queued send is accepted (202)", code == 202, f"HTTP {code} {sent}")
        check("C3", "send result is explicit: delivered or queued, with a message id", sent.get("result") in ("delivered", "queued") and bool(sent.get("message_id")), f"{sent}", only_v2=True)
        code, tagged = c.call("POST", f"/seats/{args.seat}/send", {"text": "contract check: labelled sender", "session": sid, "queue": True, "sender": "contract-test"}) if v2 else (202, {})
        check("C3", "a service sender label is accepted", code == 202, f"HTTP {code} {tagged}", only_v2=True)
        n_before = sum(len(s.get("sessions", [])) for s in c.call("GET", "/seats")[1].get("seats", []) if s.get("seat") == args.seat)
        code, _ = c.call("POST", f"/seats/{args.seat}/send", {"text": "x", "session": args.seat + ".doesnotexist", "queue": True, **({} if v2 else {"start": False})})
        n_after = sum(len(s.get("sessions", [])) for s in c.call("GET", "/seats")[1].get("seats", []) if s.get("seat") == args.seat)
        check("C3b", "send to an unknown session is refused and opens nothing", code != 202 and n_after == n_before, f"HTTP {code}, sessions {n_before} -> {n_after}")
        if args.busy_text:
            # The busy turn must be accepted and observably active before the refusal is meaningful. The run
            # slot is taken inside the chat service before the host's status shows an active run, so a turn
            # drained from the queue moments earlier can still hold the slot: retry the busy send until it is
            # accepted (202), then wait for status to say the run is active. Never sleep a fixed time.
            extra = {} if v2 else {"start": False}
            accepted, deadline = False, time.time() + 15
            while time.time() < deadline:
                code, _ = c.call("POST", f"/seats/{args.seat}/send", {"text": args.busy_text, "session": sid, "queue": False, **extra})
                if code == 202:
                    accepted = True
                    break
                time.sleep(0.1)
            check("C3c", "the busy turn is accepted (202) once earlier turns drain", accepted, "never accepted within 15 s")
            active = False
            while accepted and time.time() < deadline:
                _, cur = c.call("GET", f"/sessions/{sid}")
                if cur.get("active_run") or cur.get("state") in ("running", "waiting"):
                    active = True
                    break
                time.sleep(0.05)
            check("C3c", "status shows the busy turn as active", accepted and active, "no active_run in status within the deadline")
            code2, busy = c.call("POST", f"/seats/{args.seat}/send", {"text": "now?", "session": sid, "queue": False, **extra})
            check("C3c", "non-queued send to a busy agent is 409 run_active", code2 == 409 and busy.get("code") == "run_active", f"HTTP {code2} {busy}")
        else:
            rep.add("C3c", "busy 409", "SKIP", "no --busy-text")

        # C4
        code, view = c.call("GET", f"/sessions/{sid}")
        leaks = scan_keys(view)
        need = all(k in view for k in ("id", "seat", "state"))
        timing = bool(view.get("started_at")) and bool(view.get("last_event_at"))
        check("C4", "status has id, seat, state", code == 200 and need, f"HTTP {code} {sorted(view)}")
        check("C4", "status has started_at (incarnation) and last_event_at", timing, f"{sorted(view)}")
        check("C4", "status carries no credential, shim path or retry key", not leaks, f"{leaks}")
        if v2:
            check("C4", "status says whether the process is alive", "process_alive" in view, f"{sorted(view)}")
            incarnation = view.get("started_at")

        # C7 presence (router and monitors)
        if v2:
            code, pres = c.call("GET", f"/sessions?workstream_id={urllib.parse.quote(ctx['workstream_id'])}")
            rows = pres.get("sessions", []) if code == 200 else []
            mine = next((r for r in rows if r.get("id") == sid), {})
            check("C7", "presence lists the session by workstream, with its address fields", code == 200 and mine.get("launch_id") == launch_id and mine.get("context", {}).get("correlation_id") == ctx["correlation_id"], f"HTTP {code} {mine}")
            check("C7", "presence carries observed_at, stale_after_seconds and complete", bool(pres.get("observed_at")) and bool(pres.get("stale_after_seconds")) and pres.get("complete") is True, f"{ {k: v for k, v in pres.items() if k != 'sessions'} }")
            code, none = c.call("GET", "/sessions?workstream_id=workstream:01NOSUCH")
            check("C7", "no match is an authoritative empty list, not an error", code == 200 and none.get("sessions") == [] and none.get("complete") is True, f"HTTP {code} {none}")
        else:
            rep.add("C7", "presence", "SKIP", "tether-only")

        # C5
        if v2 and other:
            code, _ = c.call("DELETE", f"/sessions/{sid}", token=other)
            check("C5", "another principal's close is 403", code == 403, f"HTTP {code}")
        else:
            rep.add("C5", "another principal's close is 403", "SKIP", "needs --other-token-file" if v2 else "tether-only")
        code, _ = c.call("DELETE", f"/sessions/{sid}?purge=1")
        check("C5", "purge is refused (400)", code == 400, f"HTTP {code}", only_v2=True)
        code, _ = c.call("DELETE", f"/sessions/{sid}")
        check("C5", "the owner's close is 204", code == 204, f"HTTP {code}")
        created.remove(sid)
        if v2:
            code, again = c.call("POST", f"/seats/{args.seat}/sessions", body)
            check("C5b", "a retried closed launch_id returns that session and its closure, never a new one",
                  code == 200 and again.get("id") == sid and again.get("closed") is True and again.get("replayed") is True, f"HTTP {code} {again}")

            # C6
            seen, after, deadline = {}, 0, time.time() + 20
            while time.time() < deadline and not ({"session.exited", "session.closed"} <= set(seen)):
                code, ev = c.call("GET", f"/events?after={after}")
                if code != 200:
                    break
                for e in ev.get("events", []):
                    if e.get("session") == sid:
                        seen[e["kind"]] = e
                after = ev.get("next", after)
                time.sleep(0.2)
            exited, closed = seen.get("session.exited"), seen.get("session.closed")
            check("C6", "exited and closed events arrive for the session", bool(exited and closed), f"saw {sorted(seen)}")
            if exited:
                same = seen.get("session.started", {}).get("incarnation") in (None, exited.get("incarnation")) and bool(exited.get("incarnation"))
                check("C6", "exited names an incarnation, reason stop, with a last_status", same and exited.get("reason") == "stop" and bool(exited.get("last_status")), f"{exited}")
        else:
            rep.add("C6", "exit signal events", "SKIP", "tether-only (Seat Host has no events route)")
    finally:
        for s in created:  # leave nothing behind
            c.call("DELETE", f"/sessions/{s}")
    return rep


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--url", required=True, help="base URL: .../launch/v1 for Tether v2, the host root for Seat Host")
    ap.add_argument("--token-file", required=True)
    ap.add_argument("--other-token-file", help="a second launcher principal, for the foreign-close check")
    ap.add_argument("--seat", required=True, help="a concurrent seat the key may launch")
    ap.add_argument("--busy-text", help="a first-turn text that keeps the agent busy (the test fixture uses 'long')")
    ap.add_argument("--mode", choices=["tether", "seat-host"], default="tether")
    rep = run(ap.parse_args())
    n = {s: sum(1 for r in rep.rows if r[2] == s) for s in ("PASS", "FAIL", "SKIP")}
    print(f"\n{n['PASS']} passed, {n['FAIL']} failed, {n['SKIP']} skipped")
    sys.exit(1 if rep.failed else 0)


if __name__ == "__main__":
    main()
