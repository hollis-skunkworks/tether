package main

import (
	"fmt"
	"log/slog"
	"time"

	"github.com/hollis-labs/substrate/module"

	"github.com/hollis-skunkworks/tether/internal/lifecycle"
)

// A lifecycle module hooks the launch lifecycle without touching session code: it registers
// pre-start hooks and event subscribers on the bus. Each module lives in its own file and adds
// itself from init(), so modules never share a file:
//
//	func init() { registerLifecycleModule("ops-close", startOpsClose) }
//
// A module reads its own settings from app.Config and returns nil when it is not configured
// (absent config means off).
type lifecycleModule func(app *module.App, bus *lifecycle.Bus) error

var lifecycleModules = map[string]lifecycleModule{}

func registerLifecycleModule(name string, m lifecycleModule) { lifecycleModules[name] = m }

// startLifecycle builds the bus and starts every registered module. A module that fails to start
// is a start error: a half-configured hook must not look like a working one.
func startLifecycle(app *module.App) (*lifecycle.Bus, error) {
	if err := nullBindingsInConfigFile(); err != nil {
		return nil, err
	}
	if _, _, err := loadBindings(app); err != nil {
		return nil, err // a malformed binding block never starts, whether or not a hook is enabled
	}
	bus := lifecycle.New(lifecycle.Options{Log: slog.Default()})
	for name, m := range lifecycleModules {
		if err := m(app, bus); err != nil {
			bus.Close(time.Second)
			return nil, fmt.Errorf("lifecycle module %s: %w", name, err)
		}
	}
	return bus, nil
}
