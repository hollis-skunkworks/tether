package main

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
)

// A runtime profile is what an owner picks when installing an agent: a label, a model, and the
// adapter and ACP session mode the agent runs with. The id names the profile; the adapter (default:
// the id) is which configured ACP adapter runs it; the mode is the permission preset it starts in.
// So "codex" and "codex-work" are two profiles of the one codex adapter.

var profileID = regexp.MustCompile("^[a-z][a-z0-9-]{0,31}$")

// adapterModes lists, per adapter, the ACP session modes a profile may select. A mode that is not
// listed is refused: each of the omitted ones stops asking for tools, so a host that never
// consults the approvals queue or the hard floor would run the agent unattended with no brake:
// Claude's auto and bypassPermissions, Codex's agent (asks only for what it judges unsafe) and
// agent-full-access. Local has no modes.
var adapterModes = map[string][]string{
	"local":  nil,
	"codex":  {"read-only", "workspace-write"},
	"claude": {"default", "acceptEdits", "plan"},
	"agy":    {"default", "accept-edits", "plan"},
}

// defaultMode is the mode a profile gets when the catalog names none. Claude's own adapter default
// is auto, so every non-local profile sets a mode explicitly.
var defaultMode = map[string]string{"codex": "read-only", "claude": "default", "agy": "default"}

// resolveProfile fills a profile's adapter and mode and refuses an unknown adapter, a mode that
// is not on the adapter's list, and an id that is not a plain slug.
func resolveProfile(p profile) (profile, error) {
	if !profileID.MatchString(p.ID) {
		return p, errors.New("invalid profile id")
	}
	if p.Adapter == "" {
		p.Adapter = p.ID
	}
	modes, known := adapterModes[p.Adapter]
	if !known {
		return p, fmt.Errorf("unknown adapter %q", p.Adapter)
	}
	if p.Adapter == "local" {
		if p.Mode != "" {
			return p, errors.New("the local adapter has no modes")
		}
		return p, nil
	}
	if p.Mode == "" {
		p.Mode = defaultMode[p.Adapter]
	}
	if !slices.Contains(modes, p.Mode) {
		return p, fmt.Errorf("mode %q is not allowed for adapter %q", p.Mode, p.Adapter)
	}
	return p, nil
}

// validModel is a model the profile may name: an id, or for an adapter with an account the
// owner's "account default".
func validModel(p profile, m string) bool {
	return (p.Adapter != "local" && m == "account default") || modelID.MatchString(m)
}
