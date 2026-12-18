package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/hollis-skunkworks/tether/internal/terminalhost"
)

// terminalEngine serves seat-less terminal launches of the launch API (host.TerminalHost) with the
// terminal host.
type terminalEngine struct{ t *terminalhost.Host }

// asMap is the launch API's view of a terminal record: host-internal process and socket facts
// (socket path, pids, the shim's own fields) are dropped, as for ACP receipts.
func asMap(v any) map[string]any {
	b, _ := json.Marshal(v)
	out := map[string]any{}
	_ = json.Unmarshal(b, &out)
	redactTerminal(out)
	return out
}

func redactTerminal(m map[string]any) {
	for _, k := range []string{"socket", "shim_pid", "pid", "dir", "workspace", "journal"} {
		delete(m, k)
	}
	for _, v := range m {
		if sub, ok := v.(map[string]any); ok {
			redactTerminal(sub)
		}
	}
}

func (e terminalEngine) NewTerminalID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func (e terminalEngine) LaunchTerminal(ctx context.Context, id, label, adapter, dir string, env []string, launchID string, c map[string]string, ws string) (map[string]any, error) {
	st, err := e.t.LaunchSpec(ctx, terminalhost.Spec{ID: id, Label: label, Adapter: adapter, Dir: dir, Workspace: ws, Env: env, LaunchID: launchID, Context: c})
	if err != nil {
		return nil, err
	}
	return asMap(st), nil
}

func (e terminalEngine) TerminalStatus(ctx context.Context, id string) (map[string]any, error) {
	st, err := e.t.Status(ctx, id)
	if err != nil {
		return nil, err
	}
	return asMap(st), nil
}

func (e terminalEngine) TerminalControl(ctx context.Context, id, op string, hold bool) (map[string]any, error) {
	switch op {
	case "stop", "shutdown", "terminate":
		r, err := e.t.Stop(ctx, id)
		return asMap(r), err
	case "interrupt":
		r, err := e.t.Interrupt(ctx, id)
		return asMap(r), err
	case "recover", "takeover":
		if err := e.t.Takeover(ctx, id); err != nil {
			return nil, err
		}
		st, err := e.t.Status(ctx, id)
		return asMap(st), err
	case "hold":
		st, err := e.t.SetHold(ctx, id, hold)
		return asMap(st), err
	}
	return nil, fmt.Errorf("unsupported terminal operation %q", op)
}

// TerminalCapabilities is the terminal host's list in the launch API's operation names.
func (e terminalEngine) TerminalCapabilities() map[string]string {
	caps := terminalhost.Capabilities()
	for op, v := range map[string]string{
		"recover":    "supported: takeover of an unreachable shim (verified pid), POST /terminal/... for input and replay",
		"shutdown":   "supported: SIGHUP with SIGKILL fallback",
		"start":      "unsupported: a terminal session starts at launch",
		"wake":       "unsupported: a stopped terminal is not resumable; launch a new session",
		"send":       "unsupported: terminal sessions take raw input (POST /terminal/sessions/{id}/input)",
		"nudge":      "unsupported: terminal input has no delivery receipt",
		"checkpoint": "unsupported: no native state to capture",
		"reconcile":  "unsupported: no turns",
	} {
		if _, ok := caps[op]; !ok {
			caps[op] = v
		}
	}
	return caps
}
