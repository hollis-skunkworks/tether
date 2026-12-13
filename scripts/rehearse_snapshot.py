#!/usr/bin/env python3
"""Snapshot Seat Host for a disconnected rehearsal. Never starts a copied adapter."""
from pathlib import Path
import argparse
import json
import os
import shutil
import sqlite3
import tempfile
import time

def counts(db):
    assert db.execute("pragma integrity_check").fetchall() == [("ok",)]
    return {name: db.execute('select count(*) from "' + name + '"').fetchone()[0]
            for name, in db.execute("select name from sqlite_master where type='table'")
            if name.startswith("chat_") and name.replace("_", "").isalnum()}

def snapshot(source, dest):
    data = source / "seat-host/data"
    records = data / "sessions.json"
    before = records.read_bytes()
    raw = json.loads(before)
    archive = dest / "snapshot"
    archive.mkdir()
    result = {"started": time.time(), "sessions":len(raw)}
    for name in ("chat.db", "pipeline.db"):
        if not (data / name).exists():
            continue
        with sqlite3.connect((data / name).as_uri()+"?mode=ro", uri=True, timeout=20) as db:
            db.execute("vacuum into ?", (str(archive / name),))
        (archive / name).chmod(0o400)
    with sqlite3.connect((archive / "chat.db").as_uri()+"?mode=ro", uri=True) as db:
        result["counts"] = counts(db)
        conv = dict(db.execute("select id,agent from chat_conversations"))
        result["active"] = db.execute("select count(*) from chat_conversations where coalesce(active_run,'')!=''").fetchone()[0]
        result["unmatched"] = sum(conv.get(x.get("conversation_id")) != x["id"] for x in raw)
    result["sessions_stable"] = before == records.read_bytes()
    result["busy_records"] = sum(bool(x.get("active_run") or x.get("active_prompt") or x.get("queue")) for x in raw)
    result["quiescent"] = result["sessions_stable"] and not result["active"] and not result["busy_records"]
    for file in data.glob("*.json"):
        out = archive / file.name
        out.write_bytes(before if file == records else file.read_bytes())
        out.chmod(0o400)
    root = dest / "sandbox"
    work = root / "data"
    work.mkdir(parents=True)
    shutil.copyfile(archive / "chat.db",work / "chat.db")
    for x in raw:
        for key in ("shim","mcp_token","mcp_tools","surface_mcp"):
            x.pop(key,None)
        x["maintenance_hold"] = True
        x["queue_paused"] = True
    (work/"sessions.json").write_text(json.dumps(raw))
    for launch in (source / "boot").glob("*/launch.json"):
        spec = json.loads(launch.read_text())
        folder = root/"boot"/launch.parent.name
        folder.mkdir(parents=True)
        safe = {key:spec[key] for key in ("seat","schema","name","shape","max_sessions","runtime","acp") if key in spec}
        (folder/"launch.json").write_text(json.dumps(safe))
        for name in ("AGENTS.md","CLAUDE.md","seat.lock","state/progress.md","state/worklist.md"):
            path = launch.parent / name
            if path.is_file() and not path.is_symlink() and path.resolve().is_relative_to(launch.parent):
                (folder/name).parent.mkdir(exist_ok=True)
                shutil.copyfile(path,folder/name)
    result["boot_dirs"]=len(list((root/"boot").iterdir()))
    result["finished"]=time.time()
    (dest / "audit.json").write_text(json.dumps(result,indent=2))
    print(dest.name, result,flush=True)

if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("source",type=Path)
    parser.add_argument("destination",type=Path)
    args=parser.parse_args()
    os.umask(0o077)
    args.destination.mkdir(mode=0o700,parents=True,exist_ok=True)
    snapshot(args.source.resolve(),Path(tempfile.mkdtemp(prefix="copy-",dir=args.destination.resolve())))
