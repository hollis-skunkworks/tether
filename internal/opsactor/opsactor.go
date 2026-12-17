// Package opsactor is Tether v2's per-launch Ops token holder (system-alignment S12; ported from
// seat-host#37). It plugs into internal/lifecycle: a pre-start hook and an event subscriber.
//
// For each launched session it runs a trusted holder beside the agent, outside the model:
// `warden actor hold` (warden#18) enrolls the session principal under this host's launcher agent,
// keeps the session's rotating parent credential in <StateRoot>/actors/<id>/state (0700), and keeps
// <StateRoot>/actors/<id>/out/ops.token holding a live aud=ops token (15 minutes, renewed at two thirds
// of its life). The agent gets only paths in its environment. The holder's first token id goes back to
// the launch API as the fact token_jti, which Ops writes on the Registry correlation.
//
// Lifecycle, once each (events are delivered once per key and retried; every action is idempotent):
//
//	pre-start          start the holder, wait for the first token (bounded by the hook's context)
//	session.exited     stop the holder: no more renewals, the last token expires within 15 minutes
//	session.closed     stop it and run `warden actor revoke`: the credential family is revoked
//	session.detached   the host is going down, agents keep running: stop the holder, never revoke
//	session.reattached the agent survived a host restart: restart the holder from disk, never revoke
package opsactor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/hollis-skunkworks/tether/internal/lifecycle"
)

// Config says how to reach Warden and which identity the host launches under. It holds file paths only,
// never a credential.
type Config struct {
	WardenCmd string `json:"warden_cmd"` // the warden CLI
	WardenURL string `json:"warden_url"`
	// AgentCredential is the host's launcher agent parent credential file; AgentSub its sub
	// (agent:tether/<host>).
	AgentCredential string `json:"agent_credential"`
	AgentSub        string `json:"agent_sub"`
	// StateRoot holds actors/<session>/{state,out}.
	StateRoot string `json:"state_root"`
	// SessionPrefix names session principals: session:<prefix>/<seat>/<id> (default tether).
	SessionPrefix string `json:"session_prefix,omitempty"`
	Audience      string `json:"audience,omitempty"` // default ops
	Scopes        string `json:"scopes,omitempty"`   // default ops.read,ops.write
	GrantTTL      string `json:"grant_ttl,omitempty"`
	// OpsURL is exported to the agent as OPS_URL when set.
	OpsURL string `json:"ops_url,omitempty"`
}

// Valid reports whether c can start a holder.
func (c Config) Valid() error {
	if c.WardenCmd == "" || c.WardenURL == "" || c.AgentCredential == "" || c.AgentSub == "" || c.StateRoot == "" {
		return errors.New("ops_actor needs warden_cmd, warden_url, agent_credential, agent_sub and state_root")
	}
	return nil
}

func (c Config) sub(seat, id string) string {
	p := c.SessionPrefix
	if p == "" {
		p = "tether"
	}
	return "session:" + p + "/" + seat + "/" + id
}

// Holder is the hook and subscriber. Source is read at every launch, so the feature is switched on or off
// without a restart; ok=false means off.
type Holder struct {
	Source func() (Config, bool)
	Log    *slog.Logger

	mu      sync.Mutex
	running map[string]*exec.Cmd
}

func (h *Holder) log() *slog.Logger {
	if h.Log != nil {
		return h.Log
	}
	return slog.Default()
}

func (c Config) dir(id string) string       { return filepath.Join(c.StateRoot, "actors", id) }
func (c Config) tokenFile(id string) string { return filepath.Join(c.dir(id), "out", "ops.token") }
func (c Config) statusFile(id string) string {
	return filepath.Join(c.dir(id), "out", "status.json")
}

// PreStart implements lifecycle.PreStartHook.
func (h *Holder) PreStart(ctx context.Context, p lifecycle.PreStart) (map[string]string, error) {
	c, ok := h.Source()
	if !ok {
		return nil, nil
	}
	if err := h.start(c, p.Seat, p.Session); err != nil {
		return nil, err
	}
	token := c.tokenFile(p.Session)
	for {
		if fi, err := os.Stat(token); err == nil && fi.Size() > 0 {
			break
		}
		select {
		case <-ctx.Done():
			h.log().Warn("no ops token yet; the holder keeps trying", "session", p.Session)
			goto done
		case <-time.After(200 * time.Millisecond):
		}
	}
done:
	if jti := firstJTI(c.statusFile(p.Session)); jti != "" {
		p.Fact("token_jti", jti)
	}
	env := map[string]string{"OPS_TOKEN_FILE": token, "OPS_TOKEN_STATUS_FILE": c.statusFile(p.Session)}
	if c.OpsURL != "" {
		env["OPS_URL"] = c.OpsURL
	}
	return env, nil
}

// Handle implements lifecycle.Subscriber (kinds: exited, closed, detached, reattached).
func (h *Holder) Handle(ctx context.Context, e lifecycle.Event) error {
	c, ok := h.Source()
	if !ok {
		return nil
	}
	switch e.Kind {
	case lifecycle.Exited, lifecycle.Detached:
		h.stop(c, e.Session)
	case lifecycle.Closed:
		h.stop(c, e.Session)
		return h.revoke(ctx, c, e.Seat, e.Session)
	case lifecycle.Reattached:
		return h.start(c, e.Seat, e.Session)
	}
	return nil
}

func firstJTI(statusFile string) string {
	b, err := os.ReadFile(statusFile)
	if err != nil {
		return ""
	}
	var st struct {
		FirstJTI string `json:"first_jti"`
	}
	if json.Unmarshal(b, &st) != nil {
		return ""
	}
	return st.FirstJTI
}

// start runs `warden actor hold` for the session unless one already runs.
func (h *Holder) start(c Config, seat, id string) error {
	if err := c.Valid(); err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.running == nil {
		h.running = map[string]*exec.Cmd{}
	}
	if _, live := h.running[id]; live {
		return nil
	}
	dir := c.dir(id)
	for _, d := range []string{filepath.Join(dir, "state"), filepath.Join(dir, "out")} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			return err
		}
	}
	args := []string{"actor", "hold", "--url", c.WardenURL, "--credential", c.AgentCredential,
		"--sub", c.sub(seat, id), "--parent", c.AgentSub, "--display", seat + " session " + id,
		"--state-dir", filepath.Join(dir, "state"), "--token-out", c.tokenFile(id), "--status-file", c.statusFile(id),
		"--purpose", "launched seat session " + seat + "/" + id}
	if c.Audience != "" {
		args = append(args, "--audience", c.Audience)
	}
	if c.Scopes != "" {
		args = append(args, "--scope", c.Scopes)
	}
	if c.GrantTTL != "" {
		args = append(args, "--grant-ttl", c.GrantTTL)
	}
	logf, err := os.OpenFile(filepath.Join(dir, "holder.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	cmd := exec.Command(c.WardenCmd, args...) //nolint:gosec // G204: the operator-configured warden CLI
	cmd.Stdout, cmd.Stderr = logf, logf
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		_ = logf.Close()
		return fmt.Errorf("start ops token holder: %w", err)
	}
	h.running[id] = cmd
	h.log().Info("ops token holder started", "session", id, "pid", cmd.Process.Pid)
	go func() {
		err := cmd.Wait()
		_ = logf.Close()
		h.mu.Lock()
		if h.running[id] == cmd {
			delete(h.running, id)
		}
		h.mu.Unlock()
		if err != nil {
			h.log().Warn("ops token holder exited", "session", id, "err", err)
		}
	}()
	return nil
}

// stop ends the holder: no more renewals. The token already issued expires on its own.
func (h *Holder) stop(c Config, id string) {
	h.mu.Lock()
	cmd := h.running[id]
	h.mu.Unlock()
	if cmd != nil && cmd.Process != nil {
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
	}
	_ = os.Remove(c.tokenFile(id))
}

// revoke ends a closed session's credentials for good. Nothing to do when no token was ever issued.
func (h *Holder) revoke(ctx context.Context, c Config, seat, id string) error {
	if _, err := os.Stat(c.statusFile(id)); err != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, c.WardenCmd, "actor", "revoke", "--url", c.WardenURL, "--sub", c.sub(seat, id), //nolint:gosec // G204: the operator-configured warden CLI
		"--state-dir", filepath.Join(c.dir(id), "state"), "--status-file", c.statusFile(id))
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("revoke session ops credentials: %w: %s", err, clip(strings.TrimSpace(string(out)), 300))
	}
	h.log().Info("session ops credentials revoked", "session", id)
	return nil
}

func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
