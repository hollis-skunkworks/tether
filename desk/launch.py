#!/usr/bin/env python3
"""Open or stop the local Tether desk preview on Linux."""

import fcntl
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import time
import urllib.request
import webbrowser

BINARY = Path(__file__).resolve().parent / "tether-desk"
ROOT = Path(os.environ.get("XDG_DATA_HOME") or Path.home() / ".local/share") / "tether-desk-preview"
STATE = ROOT / "desk.json"
PORT = 8791
ADDRESS = f"127.0.0.1:{PORT}"
URL = "http://" + ADDRESS


def running():
    try:
        record = json.loads(STATE.read_text())
        pid = record["pid"]
        proc = Path("/proc") / str(pid)
        if (proc.stat().st_uid == os.getuid() and (proc / "exe").samefile(BINARY)
                and record["start"] == (proc / "stat").read_text().split()[21]):
            return pid
    except (KeyError, OSError, ValueError):
        pass
    return None


def launch():
    os.umask(0o077)
    ROOT.mkdir(exist_ok=True, parents=True)
    with (ROOT / "launcher.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        pid = running()
        if Path(sys.argv[0]).name == "Stop Tether":
            if pid:
                os.kill(pid, signal.SIGTERM)
                for _ in range(100):
                    if not running():
                        break
                    time.sleep(0.05)
            return

        env = dict(os.environ, TETHER_DESK_ADDR=ADDRESS, TETHER_DESK_DATA_DIR=str(ROOT))
        env.pop("SUBSTRATE_CONFIG", None)
        if not pid:
            with (ROOT / "desk.log").open("ab") as log:
                server = subprocess.Popen(
                    [BINARY, "serve"], cwd=ROOT, env=env, stdin=subprocess.DEVNULL,
                    stdout=log, stderr=log, start_new_session=True,
                )
            pid = server.pid
            start = Path(f"/proc/{pid}/stat").read_text().split()[21]
            STATE.write_text(json.dumps({"pid": pid, "start": start}))
        # Require the socket to belong to this exact preview before opening
        # a setup link. A different listener on this port must never get it.
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        for _ in range(160):
            if running() != pid:
                break
            try:
                sockets = {os.readlink(p) for p in Path(f"/proc/{pid}/fd").iterdir()}
                listening = any(
                    line[1] == f"0100007F:{PORT:04X}" and line[3] == "0A" and f"socket:[{line[9]}]" in sockets
                    for line in (r.split() for r in Path("/proc/net/tcp").read_text().splitlines()[1:])
                )
                if not listening:
                    time.sleep(0.05)
                    continue
                with opener.open(URL + "/api/setup", timeout=1) as response:
                    setup = json.load(response)["setup_required"]
                break
            except (OSError, KeyError, ValueError):
                time.sleep(0.05)
        else:
            raise RuntimeError("The desk did not start. See the preview log.")
        if running() != pid:
            raise RuntimeError("Could not start Tether. Check port 8791 and the preview log.")

        destination = URL
        if setup:
            result = subprocess.run(
                [BINARY, "identity", "setup-link", "--url", URL],
                cwd=ROOT, env=env, check=True, capture_output=True, text=True,
            )
            link = re.search(re.escape(URL) + r"/setup#t=setup_[a-zA-Z0-9_-]+", result.stdout)
            if not link:
                raise RuntimeError("Could not prepare owner setup.")
            destination = link.group()
        if not webbrowser.open(destination):
            raise RuntimeError("Could not open a browser. Check your default browser.")


if __name__ == "__main__":
    launch()
