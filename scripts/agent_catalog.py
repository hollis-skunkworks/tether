#!/usr/bin/env python3
"""Export versioned role descriptions and authored skill documents, never live boot state."""
import argparse
import json
import re
import subprocess
from pathlib import Path

import yaml

parser = argparse.ArgumentParser()
parser.add_argument("repository",type=Path)
parser.add_argument("model")
parser.add_argument("--codex",action="store_true")
parser.add_argument("--codex-work",action="store_true",help="also offer Codex with workspace-write (edits inside its workspace)")
parser.add_argument("--claude",action="store_true",help="offer Claude in acceptEdits mode (edits in its workspace; shell and other tools asked)")
parser.add_argument("--agy",action="store_true",help="offer Agy in its default ask mode")
parser.add_argument("--local-model", action="append", default=[])
parser.add_argument("--codex-model", action="append", default=[])
parser.add_argument("--codex-work-model", action="append", default=[],help="default: the --codex-model list")
parser.add_argument("--claude-model", action="append", default=[])
parser.add_argument("--agy-model", action="append", default=[])
args = parser.parse_args()

def git(*argv):
    return subprocess.check_output(["git",*argv],cwd=args.repository,text=True)

rev=git("rev-parse","HEAD").strip()
def read(path):
    return git("show",rev+":"+path)

files=set(git("ls-tree","--name-only","-r",rev).splitlines())
catalog={"revision":rev,"templates":[],"profiles":[{"id":"local","label":"Local · text only","model":args.model}],"skill_text":{}}
catalog["profiles"][0]["models"] = args.local_model
if args.codex or args.codex_model:
    catalog["profiles"].append({"id":"codex","label":"Codex · read-only workspace","model":"account default","models":args.codex_model})
# Each profile names an adapter (default: its id) and an ACP session mode. Tether refuses a mode that
# skips asking (Claude auto and bypassPermissions, Codex agent and agent-full-access), so none is offered.
if args.codex_work or args.codex_work_model:
    catalog["profiles"].append({"id":"codex-work","adapter":"codex","mode":"workspace-write","label":"Codex · works in its workspace; other writes and the network are asked","model":"account default","models":args.codex_work_model or args.codex_model})
if args.claude or args.claude_model:
    catalog["profiles"].append({"id":"claude","mode":"acceptEdits","label":"Claude · works in its workspace; shell and other tools are asked","model":"account default","models":args.claude_model})
if args.agy or args.agy_model:
    catalog["profiles"].append({"id":"agy","mode":"default","label":"Agy · asks before edits and commands","model":"account default","models":args.agy_model})
for name in sorted(files):
    match=re.fullmatch(r"seats/([a-z][a-z0-9-]{0,47})/seat.yaml",name)
    if not match:
        continue
    role=match[1]
    doc=f"seats/{role}/AGENTS.md"
    if doc not in files:
        continue
    spec=yaml.safe_load(read(name))
    if role!=spec["id"]:
        raise ValueError("Unexpected definition ID")
    skills=[]
    for skill in (spec.get("skills") or {}).get("own") or []:
        source=f"skills/{skill}/SKILL.md"
        if source in files and re.fullmatch("[a-z][a-z0-9-]{0,47}",skill):
            skills.append(skill)
            catalog["skill_text"][skill]=read(source)
    catalog["templates"].append(dict(id=role,name=spec["name"],summary=spec.get("summary",""),
        instructions=read(doc),skills=skills))
print(json.dumps(catalog))
