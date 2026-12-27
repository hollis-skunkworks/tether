package main

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"strings"

	"github.com/hollis-labs/substrate/module"

	"github.com/hollis-skunkworks/tether/internal/lifecycle"
	"github.com/hollis-skunkworks/tether/internal/opsactor"
)

// The per-launch Ops token holder (system-alignment S12; docs/ops-actor-tokens.md). Settings come from the
// `ops_actor` config block; absent means off. Give the settings inline, or name a JSON file in
// `config_file` that is read at every launch, so the holder is switched on or off without a restart.
func init() { registerLifecycleModule("ops-actor", startOpsActor) }

type opsActorSettings struct {
	opsactor.Config
	// ConfigFile, when set, is read at every launch instead of the inline settings (a missing file is off).
	ConfigFile string `json:"config_file,omitempty"`
}

// opsActorSource is the holder's settings source once configured (the mailbox reads the session's
// messaging token path from it); nil when ops_actor is off.
var opsActorSource func() (opsactor.Config, bool)

func startOpsActor(app *module.App, bus *lifecycle.Bus) error {
	raw, ok := app.Config["ops_actor"]
	if !ok || raw == nil {
		return nil
	}
	b, err := json.Marshal(raw)
	if err != nil {
		return fmt.Errorf("ops_actor config: %w", err)
	}
	var s opsActorSettings
	dec := json.NewDecoder(strings.NewReader(string(b)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&s); err != nil {
		return fmt.Errorf("ops_actor config: %w", err)
	}
	source := func() (opsactor.Config, bool) { return s.Config, true }
	if s.ConfigFile != "" {
		file := s.ConfigFile
		source = func() (opsactor.Config, bool) {
			data, err := os.ReadFile(file)
			if err != nil {
				return opsactor.Config{}, false
			}
			var c opsactor.Config
			if json.Unmarshal(data, &c) != nil || c.Valid() != nil {
				slog.Warn("ops_actor config_file unreadable or incomplete; launching without an ops token")
				return opsactor.Config{}, false
			}
			return c, true
		}
	} else if err := s.Config.Valid(); err != nil {
		return err
	}
	opsActorSource = source
	sel, err := hookSelector(app, "ops-actor", true)
	if err != nil {
		return err
	}
	opsActorSelector = sel
	h := &opsactor.Holder{Source: source}
	bus.AddPreStartFor("ops-actor", h, sel)
	bus.SubscribeFor("ops-actor", h, sel, lifecycle.Exited, lifecycle.Closed, lifecycle.Detached, lifecycle.Reattached)
	return nil
}
