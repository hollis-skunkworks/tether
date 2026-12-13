#!/usr/bin/env python3
"""Single-session ACP adapter. Only text reaches the configured loopback model."""
import http.client
import json
import os
from pathlib import Path
import re
import secrets
import sys
import threading

os.umask(0o077)
state = Path(".history")
state.mkdir(mode=0o700, exist_ok=True)
if state.is_symlink():
    raise RuntimeError("Invalid history directory")
lock = threading.RLock()
session = None
active = None
connection = None
model = os.environ["TETHER_MODEL"]
# Optional model=port overrides are operator arguments, never supplied by chat.
ports = dict(arg.rsplit("=", 1) for arg in sys.argv[2:])
port = int(ports.get(model, sys.argv[1]))


def reply(rid, value=None, error=None):
    obj = {"jsonrpc": "2.0", "id": rid}
    if error:
        obj["error"] = {"code": -32001, "message": error}
    else:
        obj["result"] = value
    with lock:
        print(json.dumps(obj), flush=True)


def path(ref):
    if not isinstance(ref, str) or not re.fullmatch("[a-f0-9]{32}", ref):
        raise ValueError("Unknown reference")
    return state / (ref + ".json")


def read(ref):
    p = path(ref)
    if p.is_symlink():
        raise ValueError("Unknown reference")
    data = json.loads(p.read_bytes())
    if data.get("model") != model or not isinstance(data.get("messages"), list):
        raise ValueError("Incompatible session")
    return data["messages"]


def save(ref, history):
    p = path(ref)
    tmp = state / (secrets.token_hex(16) + ".tmp")
    with tmp.open("x") as f:
        json.dump({"model":model, "messages":history}, f)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, p)
    fd = os.open(state, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def prompt(rid, ref, text, job):
    global active, connection
    client = http.client.HTTPConnection("127.0.0.1", port, timeout=95)
    try:
        instruction = Path("AGENTS.md").read_text()
        if len(text.encode()) > 6000:
            raise ValueError("Input too large")
        rules = ("You are a text-only assistant. Use the role description below as guidance. "
                 "You have no tools, network, files or other agents. Never claim to have used them. "
                 "Answer the user directly.\n" + instruction)
        history = read(ref)
        messages = [{"role":"user","content":text}]
        budget = 10800 - len(text.encode())
        for turn in reversed(history[-5:]):
            budget -= sum(len(m["content"].encode()) for m in turn)
            if budget < 0:
                break
            messages = turn + messages
        request = {"model": model, "messages": [{"role":"system","content":rules}] + messages,
                   "max_tokens": 512, "stream": False, "temperature": 0.2}
        with lock:
            if active is not job:
                return
            connection = client
        client.request("POST","/v1/chat/completions",json.dumps(request),{"Content-Type":"application/json"})
        res = client.getresponse()
        if res.status != 200:
            raise ValueError("model error")
        content = json.loads(res.read(1<<20))["choices"][0]["message"]["content"].strip()
        if not content:
            raise ValueError("no output")
        with lock:
            if active is not job:
                return
            save(ref, (history + [[messages[-1],{"role":"assistant","content":content}]])[-12:])
            print(json.dumps({"jsonrpc":"2.0","method":"session/update","params":{
                "sessionId":ref,"update":{"sessionUpdate":"agent_message_chunk",
                "content":{"type":"text","text":content}}}}),flush=True)
            active = None
            connection = None
            reply(rid, {"stopReason":"end_turn"})
    except Exception:
        with lock:
            if active is job:
                active = None
                connection = None
                reply(rid, error="Local model unavailable or context too long. Shorten the message and retry.")
    finally:
        client.close()


for line in sys.stdin:
    msg = json.loads(line)
    rid, cmd, params = msg.get("id"), msg.get("method"), msg.get("params") or {}
    with lock:
        try:
            if cmd == "initialize":
                reply(rid, {"protocolVersion":1, "agentInfo":{"name":"tether-local","version":"1"},
                            "agentCapabilities":{"sessionCapabilities":{"resume":{}}}})
            elif cmd == "session/cancel" and active and params.get("sessionId")==session:
                cancelled = active[0]
                active = None
                if connection:
                    connection.close()
                reply(cancelled, {"stopReason":"cancelled"})
            elif rid is None:
                continue
            elif active:
                reply(rid, error="Busy")
            elif cmd == "session/new":
                session = secrets.token_hex(16)
                save(session, [])
                reply(rid, {"sessionId":session})
            elif cmd == "session/resume":
                read(params["sessionId"])
                session = params["sessionId"]
                reply(rid, {"sessionId":session})
            elif cmd == "session/prompt" and session and session == params["sessionId"]:
                text = "\n".join(m["text"] for m in params["prompt"] if m.get("type")=="text")
                active = [rid]
                threading.Thread(target=prompt,args=(rid,session,text,active),daemon=True).start()
            else:
                reply(rid,error="Unsupported request")
        except (KeyError, ValueError, OSError):
            reply(rid,error="Session cannot be restored")
