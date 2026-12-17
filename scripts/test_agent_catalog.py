#!/usr/bin/env python3
"""The catalog script offers the runtime profiles the flags ask for, and today's output is unchanged."""
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

try:
    import yaml  # noqa: F401  (agent_catalog.py needs it)
except ImportError:
    print("skipped: PyYAML is not installed")
    sys.exit(0)

SCRIPT = Path(__file__).with_name("agent_catalog.py")


def repo(root):
    seat = root / "seats" / "helper"
    seat.mkdir(parents=True)
    (seat / "seat.yaml").write_text("id: helper\nname: Helper\nsummary: Helps\n")
    (seat / "AGENTS.md").write_text("Be helpful.\n")
    for argv in (["init", "-q"], ["add", "-A"], ["-c", "user.email=t@example.invalid", "-c", "user.name=t", "commit", "-q", "-m", "x"]):
        subprocess.run(["git", *argv], cwd=root, check=True)


def catalog(root, *flags):
    out = subprocess.run([sys.executable, "-I", str(SCRIPT), str(root), "local-model", *flags], capture_output=True, text=True, check=True).stdout
    return json.loads(out)


class AgentCatalog(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.root = Path(cls.tmp.name)
        repo(cls.root)

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()

    def test_today_is_unchanged(self):
        self.assertEqual([p["id"] for p in catalog(self.root)["profiles"]], ["local"])
        c = catalog(self.root, "--codex", "--local-model", "q", "--codex-model", "sol")["profiles"]
        self.assertEqual(c[1], {"id": "codex", "label": "Codex · read-only workspace", "model": "account default", "models": ["sol"]})
        self.assertEqual(c[0]["models"], ["q"])

    def test_new_profiles(self):
        ps = {p["id"]: p for p in catalog(self.root, "--codex", "--codex-work", "--claude", "--agy", "--codex-model", "sol",
                                             "--claude-model", "opus", "--claude-model", "sonnet", "--agy-model", "gemini-4-neon")["profiles"]}
        self.assertEqual(list(ps), ["local", "codex", "codex-work", "claude", "agy"])
        self.assertEqual((ps["codex-work"]["adapter"], ps["codex-work"]["mode"]), ("codex", "workspace-write"))
        self.assertEqual(ps["codex-work"]["models"], ["sol"])  # defaults to the codex list
        self.assertEqual(ps["claude"]["mode"], "acceptEdits")
        self.assertNotIn("adapter", ps["claude"])  # the adapter is the id
        self.assertEqual(ps["claude"]["models"], ["opus", "sonnet"])
        self.assertEqual(ps["agy"]["mode"], "default")
        for p in ps.values():
            self.assertNotIn(p.get("mode"), ("auto", "bypassPermissions", "agent", "agent-full-access"))
        self.assertEqual(ps["claude"]["label"], "Claude · works in its workspace")
        self.assertEqual(ps["codex-work"]["label"], "Codex · works in its workspace")
        self.assertEqual(ps["agy"]["label"], "Agy · asks before editing")
        for p in ps.values():
            self.assertLessEqual(len(p["label"]), 40)  # the install dialog shows each on one button
        self.assertEqual(ps["codex-work"]["models"], catalog(self.root, "--codex-work", "--codex-model", "sol")["profiles"][1]["models"])

    def test_a_model_list_alone_turns_the_profile_on(self):
        ids = [p["id"] for p in catalog(self.root, "--claude-model", "opus")["profiles"]]
        self.assertEqual(ids, ["local", "claude"])


if __name__ == "__main__":
    unittest.main()
