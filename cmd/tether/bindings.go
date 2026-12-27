package main

import (
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"strings"

	"github.com/hollis-labs/substrate/module"
	"gopkg.in/yaml.v3"

	"github.com/hollis-skunkworks/tether/internal/host"
	"github.com/hollis-skunkworks/tether/internal/lifecycle"
)

// Hook bindings scope the optional integration hooks (ops-actor, ops-close, mailbox, ops-lease) to
// sessions of explicitly named, host-verified principals. The `lifecycle_bindings` config block:
//
//	"lifecycle_bindings": {
//	  "shared_host": true,
//	  "hooks": {
//	    "ops-actor": {"principals": ["agent:ops/launcher"]},
//	    "ops-close": {"principals": ["agent:ops/launcher"]},
//	    "mailbox":   {"principals": ["agent:ops/launcher"]},
//	    "ops-lease": {"principals": ["agent:ops/launcher"]}
//	  }
//	}
//
// A principal is the authenticated launch-API caller the host recorded when it opened the session
// (Record.Principal, the launch ledger's namespace). Nothing a caller supplies (context, session name,
// seat name) selects a hook. Rules:
//
//   - no lifecycle_bindings block: every hook applies to every session (dedicated-host behaviour).
//   - block present: a hook applies only to sessions whose recorded principal is listed for it. A hook
//     with no entry applies to nothing. Owner-opened and principal-less sessions are never selected.
//   - shared_host true: a configured hook module with no entry is a start error instead of a silent off.
//   - mailbox and ops-lease need the session's ops-actor token, so they are further limited to the
//     sessions ops-actor selects.
//   - a malformed block (unknown field, "*", empty list, bad principal) is a start error.
type bindingSettings struct {
	SharedHost bool                   `json:"shared_host,omitempty"`
	Hooks      map[string]hookBinding `json:"hooks"`
}

type hookBinding struct {
	Principals []string `json:"principals"`
}

var principalRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:@/-]{0,127}$`)

var bindableHooks = map[string]bool{"ops-actor": true, "ops-close": true, "mailbox": true, "ops-lease": true}

// hookSelector returns the selector for a hook. enabled says whether the hook's own config is on,
// which matters only to shared_host's missing-binding check.
func hookSelector(app *module.App, name string, enabled bool) (lifecycle.Selector, error) {
	b, present, err := loadBindings(app)
	if err != nil {
		return nil, err
	}
	if !present {
		return nil, nil // legacy: select everything
	}
	e, ok := b.Hooks[name]
	if !ok {
		if b.SharedHost && enabled {
			return nil, fmt.Errorf("lifecycle_bindings: shared_host is set and %s is configured but has no binding", name)
		}
		return func(lifecycle.Subject) bool { return false }, nil
	}
	set := make(map[string]bool, len(e.Principals))
	for _, p := range e.Principals {
		set[p] = true
	}
	return func(s lifecycle.Subject) bool { return s.Principal != "" && set[s.Principal] }, nil
}

func loadBindings(app *module.App) (bindingSettings, bool, error) {
	var b bindingSettings
	raw, ok := app.Config["lifecycle_bindings"]
	if !ok {
		return b, false, nil
	}
	// A null block (JSON null, a bare YAML key) is malformed, not absent: absent selects every
	// session, so reading null as absent would turn a half-written binding into "all hooks, all sessions".
	if raw == nil {
		return b, true, fmt.Errorf("lifecycle_bindings is null: remove the key to apply every hook to every session, or give it hooks")
	}
	enc, err := json.Marshal(raw)
	if err != nil {
		return b, true, fmt.Errorf("lifecycle_bindings config: %w", err)
	}
	dec := json.NewDecoder(strings.NewReader(string(enc)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&b); err != nil {
		return b, true, fmt.Errorf("lifecycle_bindings config: %w", err)
	}
	for name, e := range b.Hooks {
		if !bindableHooks[name] {
			return b, true, fmt.Errorf("lifecycle_bindings: unknown hook %q", name)
		}
		if len(e.Principals) == 0 {
			return b, true, fmt.Errorf("lifecycle_bindings: hook %q needs at least one principal (remove the entry to turn it off)", name)
		}
		for _, p := range e.Principals {
			if !principalRE.MatchString(p) || p == "anonymous" {
				return b, true, fmt.Errorf("lifecycle_bindings: hook %q has an invalid principal %q", name, p)
			}
		}
	}
	return b, true, nil
}

// nullBindingsInConfigFile reports a top-level `lifecycle_bindings` that is null in the SUBSTRATE_CONFIG
// file (`lifecycle_bindings: null`, or a bare YAML key whose children were mis-indented). Substrate's
// config module skips null top-level keys, so app.Config cannot tell such a block from an absent one,
// and absent means "every hook, every session". The file has already been read and parsed by the config
// module; it is parsed again here with the same YAML decoder, for this one key only.
func nullBindingsInConfigFile() error {
	path := os.Getenv("SUBSTRATE_CONFIG")
	if path == "" {
		return nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil // the config module reports an unreadable file
	}
	var top map[string]any
	if yaml.Unmarshal(raw, &top) != nil {
		return nil // and an unparsable one
	}
	if v, ok := top["lifecycle_bindings"]; ok && v == nil {
		return fmt.Errorf("lifecycle_bindings is null in %s: remove the key to apply every hook to every session, or give it hooks", path)
	}
	return nil
}

// both selects what two selectors both select; nil is "everything".
func both(a, b lifecycle.Selector) lifecycle.Selector {
	switch {
	case a == nil:
		return b
	case b == nil:
		return a
	}
	return func(s lifecycle.Subject) bool { return a(s) && b(s) }
}

// opsActorSelector is ops-actor's selector, kept for the modules that depend on its token.
var opsActorSelector lifecycle.Selector

// selectsStatus reports whether sel selects a live session's status.
func selectsStatus(sel lifecycle.Selector, st host.Status) bool {
	return sel == nil || sel(lifecycle.Subject{Session: st.ID, Seat: st.Seat, Principal: st.Principal})
}
