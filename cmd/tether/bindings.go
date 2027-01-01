package main

import (
	"encoding/json"
	"fmt"
	"log/slog"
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
//   - no lifecycle_bindings block: consumer guard selects the configured consumer and unstamped sessions.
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
		return consumerHookSelector(app, name)
	}
	e, ok := b.Hooks[name]
	if !ok {
		if b.SharedHost && enabled {
			return nil, fmt.Errorf("lifecycle_bindings: shared_host is set and %s is configured but has no binding", name)
		}
		// An empty block (no hook bound at all) next to a configured hook would quietly turn that hook off
		// for every session, the Ops sessions included: a silent outage, so it is refused. An empty block
		// with no bindable hook configured changes nothing and starts.
		if len(b.Hooks) == 0 && enabled {
			return nil, fmt.Errorf("lifecycle_bindings is empty and %s is configured but has no binding", name)
		}
		return func(lifecycle.Subject) bool { return false }, nil
	}
	set := make(map[string]bool, len(e.Principals))
	for _, p := range e.Principals {
		set[p] = true
	}
	// Matched with the same provenance rule as written: a stored principal that is not a verified one
	// (from an earlier build) selects nothing.
	return func(s lifecycle.Subject) bool { return host.ValidPrincipal(s.Principal) && set[s.Principal] }, nil
}

// consumerHookSelector is a compatibility policy, not an authentication boundary. Unstamped
// sessions retain legacy behavior. Explicit principal bindings always take precedence.
func consumerHookSelector(app *module.App, name string) (lifecycle.Selector, error) {
	var cfg struct {
		ConsumerGuard     string `json:"consumer_guard"`
		LifecycleConsumer string `json:"lifecycle_consumer"`
	}
	raw, err := json.Marshal(app.Config["tether"])
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return nil, err
	}
	if !host.ValidConsumerGuard(cfg.ConsumerGuard) {
		return nil, fmt.Errorf("invalid consumer_guard %q", cfg.ConsumerGuard)
	}
	if cfg.LifecycleConsumer == "" {
		cfg.LifecycleConsumer = "ops"
	}
	if !host.ValidConsumer(cfg.LifecycleConsumer) {
		return nil, fmt.Errorf("invalid lifecycle_consumer %q", cfg.LifecycleConsumer)
	}
	if cfg.ConsumerGuard == "" || cfg.ConsumerGuard == host.ConsumerGuardOff {
		return nil, nil
	}
	return func(s lifecycle.Subject) bool {
		selected := s.Consumer == "" || s.Consumer == cfg.LifecycleConsumer
		slog.Info("lifecycle consumer selection", "hook", name, "session", s.Session, "consumer", s.Consumer, "selected", selected)
		return selected
	}, nil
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
			// principalRE already refuses the auth-off operator ("operator(off-mode)" has parentheses);
			// host.ValidPrincipal is the shared provenance rule and refuses it and "anonymous" by name.
			if !principalRE.MatchString(p) || !host.ValidPrincipal(p) {
				return b, true, fmt.Errorf("lifecycle_bindings: hook %q has an invalid principal %q", name, p)
			}
		}
	}
	return b, true, nil
}

// nullBindingsInConfigFile reports a top-level `lifecycle_bindings` that is null or empty in the
// SUBSTRATE_CONFIG file (`lifecycle_bindings: null`, `lifecycle_bindings: ""`, or a bare YAML key whose
// children were mis-indented). Substrate's config module skips null top-level keys, so app.Config cannot
// tell such a block from an absent one, and absent means "every hook, every session".
//
// This re-parse may only ADD that one refusal. It reads the same source as the config module
// (SUBSTRATE_CONFIG; no variable, no file: nothing to check). When the file decodes into map[string]any,
// as the config module decodes it (merge keys included), that decode is authoritative: a present nil or
// blank string refuses, anything else is accepted. Only when that decode fails (odd keys elsewhere) does it
// fall back to finding the one key's YAML node (effectiveKey). Substrate's own decode already refuses such a
// file at start, so the fallback is hardening: this helper's verdict never depends on that.
// Anything else it cannot read (an unreadable or unparsable file, a document that is not a mapping) is the
// config module's business: it is logged at debug and the start continues.
//
// TODO(follow-up): substrate modules/config should preserve explicit nulls; remove this re-parse when it
// does. The file is read twice, so this assumes a stable regular file.
func nullBindingsInConfigFile() error {
	path := os.Getenv("SUBSTRATE_CONFIG")
	if path == "" {
		return nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		slog.Debug("lifecycle_bindings null check skipped: config file not readable", "err", err)
		return nil
	}
	nullErr := fmt.Errorf("lifecycle_bindings is null in %s: remove the key to apply every hook to every session, or give it hooks", path)
	emptyErr := fmt.Errorf("lifecycle_bindings is empty in %s: remove the key to apply every hook to every session, or give it hooks", path)
	var top map[string]any
	if err := yaml.Unmarshal(raw, &top); err == nil {
		v, present := top["lifecycle_bindings"]
		switch s, isString := v.(string); {
		case !present:
			return nil
		case v == nil:
			return nullErr
		case isString && strings.TrimSpace(s) == "":
			return emptyErr
		}
		return nil
	} else {
		slog.Debug("lifecycle_bindings null check: map decode failed, reading the key's node instead", "path", path, "err", err)
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		slog.Debug("lifecycle_bindings null check skipped: config file not parsable", "path", path, "err", err)
		return nil
	}
	if len(doc.Content) == 0 {
		return nil // an empty document has no key
	}
	root := doc.Content[0]
	if root.Kind != yaml.MappingNode {
		slog.Debug("lifecycle_bindings null check skipped: config file is not a mapping", "path", path)
		return nil
	}
	v, ok := effectiveKey(root, "lifecycle_bindings", 0)
	if !ok || v.Kind != yaml.ScalarNode {
		return nil // absent, or a mapping (the block) or anything else: loadBindings judges what the config module kept
	}
	switch {
	case v.ShortTag() == "!!null":
		return nullErr
	case strings.TrimSpace(v.Value) == "":
		return emptyErr
	}
	return nil
}

// effectiveKey is the value node of key in mapping m as a YAML map decode sees it, merge keys included: an
// explicit key wins over merged ones wherever it appears; a `<<` value is a mapping, an alias to one or a
// sequence of them, and among those the earlier wins (the precedence yaml.v3 uses when Substrate's config
// module decodes the file). Aliases are resolved; anything that is not a mapping contributes nothing.
// It is only the fallback for files the map decode refuses; its depth cap (32) applies only there.
func effectiveKey(m *yaml.Node, key string, depth int) (*yaml.Node, bool) {
	m = resolveAlias(m)
	if m == nil || m.Kind != yaml.MappingNode || depth > 32 {
		return nil, false
	}
	for i := 0; i+1 < len(m.Content); i += 2 {
		if k := m.Content[i]; k.Kind == yaml.ScalarNode && k.ShortTag() != "!!merge" && k.Value == key {
			return resolveAlias(m.Content[i+1]), true
		}
	}
	for i := 0; i+1 < len(m.Content); i += 2 {
		if k := m.Content[i]; k.Kind != yaml.ScalarNode || k.ShortTag() != "!!merge" {
			continue
		}
		src := resolveAlias(m.Content[i+1])
		if src == nil {
			continue
		}
		sources := []*yaml.Node{src}
		if src.Kind == yaml.SequenceNode {
			sources = src.Content
		}
		for _, s := range sources {
			if v, ok := effectiveKey(s, key, depth+1); ok {
				return v, true
			}
		}
	}
	return nil, false
}

func resolveAlias(n *yaml.Node) *yaml.Node {
	for i := 0; n != nil && n.Kind == yaml.AliasNode && i < 32; i++ {
		n = n.Alias
	}
	return n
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
	return sel == nil || sel(lifecycle.Subject{Session: st.ID, Seat: st.Seat, Principal: st.Principal, Consumer: st.LaunchContext["consumer"]})
}
