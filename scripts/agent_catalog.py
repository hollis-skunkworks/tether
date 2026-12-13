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
parser.add_argument("--local-model", action="append", default=[])
parser.add_argument("--codex-model", action="append", default=[])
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
