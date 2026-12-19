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
	// Gateway, when set, also keeps a token for the MCP gateway in <StateRoot>/actors/<id>/out/
	// gateway.token (path exported as MCP_GATEWAY_TOKEN_FILE), for the session's own MCP connections.
	Gateway *Gateway `json:"gateway,omitempty"`
	// Messaging, when set, keeps the session's own Messaging token (default audience messaging; scopes
	// e.g. messaging.agent,messaging.read) in out/messaging.token, exported as MESSAGING_TOKEN_FILE with
	// MESSAGING_SESSION (the session id) and MESSAGING_URL (Messaging.URL). The runtime's mailbox pump
	// and the agent's messaging MCP use it (CW-20261218-0056/0057). Same grant path as the gateway.
	Messaging *Gateway `json:"messaging,omitempty"`
	// GrantRenew is how often each of a running session's grants (ops, gateway, messaging) is renewed
	// by its own self-request (renew.go). Grants last GrantTTL (default 24h); default 12h.
	GrantRenew string `json:"grant_renew,omitempty"`
}

// Gateway is the session's second audience. The session requests the grant itself, once, with its own
// parent credential (`warden request`; ground tier under the fleet's self-grant policy), then a second
// `actor hold` on the same state dir keeps the token. Only the ops holder revokes: revoking the
// session's credential family ends both tokens.
type Gateway struct {
	Audience string `json:"audience,omitempty"` // default mcp-gateway (messaging for Config.Messaging)
	Scopes   string `json:"scopes"`             // e.g. mcp-gateway.use,mcp-gateway.ops.read
	TTL      string `json:"ttl,omitempty"`      // grant lifetime, default 24h (the launch lease)
	// URL is exported to the agent (MESSAGING_URL) for the messaging audience; unused for the gateway.
	URL string `json:"url,omitempty"`
}

// extra is one audience the session holds beside ops, with its own grant marker, token, status and
// holder key; all share the session's parent and credential family.
type extra struct {
	name       string // gateway | messaging: file and key names
	defaultAud string
	tokenEnv   string
	purpose    string
	g          *Gateway
}

func (e extra) audience() string {
	if e.g.Audience == "" {
		return e.defaultAud
	}
	return e.g.Audience
}

// extras are the configured audiences beside ops, in a fixed order.
func (c Config) extras() []extra {
	var out []extra
	if c.Gateway != nil {
		out = append(out, extra{name: "gateway", defaultAud: "mcp-gateway", tokenEnv: "MCP_GATEWAY_TOKEN_FILE", purpose: "mcp gateway", g: c.Gateway})
	}
	if c.Messaging != nil {
		out = append(out, extra{name: "messaging", defaultAud: "messaging", tokenEnv: "MESSAGING_TOKEN_FILE", purpose: "messaging", g: c.Messaging})
	}
	return out
}

// sessionParent is where `actor hold` keeps the session's rotating parent credential in its state dir.
const sessionParent = "session.parent"

// Valid reports whether c can start a holder.
func (c Config) Valid() error {
	if c.WardenCmd == "" || c.WardenURL == "" || c.AgentCredential == "" || c.AgentSub == "" || c.StateRoot == "" {
		return errors.New("ops_actor needs warden_cmd, warden_url, agent_credential, agent_sub and state_root")
	}
	if c.GrantRenew != "" {
		if d, err := time.ParseDuration(c.GrantRenew); err != nil || d <= 0 {
			return fmt.Errorf("ops_actor.grant_renew must be a positive duration, got %q", c.GrantRenew)
		}
	}
	for _, e := range c.extras() {
		if strings.TrimSpace(e.g.Scopes) == "" {
			return fmt.Errorf("ops_actor.%s needs scopes", e.name)
		}
	}
	return nil
}

// Principal is the session's Warden principal, session:<prefix>/<seat>/<id>.
func (c Config) Principal(seat, id string) string { return c.sub(seat, id) }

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
	// renewers are the sessions' grant renewal loops (renew.go).
	renewers map[string]chan struct{}
	// RenewCheck is how often due grants are checked (default 10m; tests shorten it).
	RenewCheck time.Duration
}

func (h *Holder) log() *slog.Logger {
	if h.Log != nil {
		return h.Log
	}
	return slog.Default()
}

func (c Config) dir(id string) string       { return filepath.Join(c.StateRoot, "actors", id) }
func (c Config) tokenFile(id string) string { return filepath.Join(c.dir(id), "out", "ops.token") }

// TokenFile is where the session's ops token is kept (the runtime's Ops lease heartbeat reads it).
func (c Config) TokenFile(id string) string { return c.tokenFile(id) }
func (c Config) statusFile(id string) string {
	return filepath.Join(c.dir(id), "out", "status.json")
}
func (c Config) gatewayTokenFile(id string) string { return c.extraTokenFile("gateway", id) }

// MessagingTokenFile is where the session's Messaging token is kept (the runtime's mailbox reads it).
func (c Config) MessagingTokenFile(id string) string { return c.extraTokenFile("messaging", id) }

func (c Config) extraTokenFile(name, id string) string {
	return filepath.Join(c.dir(id), "out", name+".token")
}
func (c Config) extraGranted(name, id string) string {
	return filepath.Join(c.dir(id), "state", name+".granted")
}
func (c Config) extraStatusFile(name, id string) string {
	return filepath.Join(c.dir(id), "out", name+"-status.json")
}

// extraKey names an extra audience's holder in Holder.running.
func extraKey(name, id string) string { return id + "#" + name }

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
	// Wait for the token AND its status document: `warden actor hold` writes the token first, then
	// the status (each atomically), so a token alone doesn't yet say which jti it is. Reading the
	// status once, right after the token appeared, could miss token_jti (CW-20261219-0019).
	jti := ""
	for {
		if fi, err := os.Stat(token); err == nil && fi.Size() > 0 {
			if jti = firstJTI(c.statusFile(p.Session)); jti != "" {
				break
			}
		}
		select {
		case <-ctx.Done():
			h.log().Warn("no ops token and status yet; the holder keeps trying", "session", p.Session)
			goto done
		case <-time.After(100 * time.Millisecond):
		}
	}
done:
	if jti != "" {
		p.Fact("token_jti", jti)
	}
	env := map[string]string{"OPS_TOKEN_FILE": token, "OPS_TOKEN_STATUS_FILE": c.statusFile(p.Session)}
	if c.OpsURL != "" {
		env["OPS_URL"] = c.OpsURL
	}
	for _, e := range c.extras() {
		// The path is exported even when the grant failed: the MCP bridge names a missing token file
		// in its 401, which is the clearest place for the agent to see it.
		env[e.tokenEnv] = c.extraTokenFile(e.name, p.Session)
		if e.name == "messaging" {
			env["MESSAGING_SESSION"] = p.Session
			if e.g.URL != "" {
				env["MESSAGING_URL"] = e.g.URL
			}
		}
		if err := h.ensureGrant(ctx, c, e, p.Seat, p.Session); err != nil {
			h.log().Warn("no "+e.audience()+" grant; the session's "+e.name+" access will be refused", "session", p.Session, "err", err)
		} else if err := h.startExtra(c, e, p.Seat, p.Session); err != nil {
			h.log().Warn(e.audience()+" token holder did not start", "session", p.Session, "err", err)
		}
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
		if err := h.start(c, e.Seat, e.Session); err != nil {
			return err
		}
		for _, x := range c.extras() {
			if err := h.startExtra(c, x, e.Seat, e.Session); err != nil {
				return err
			}
		}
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
	dir := c.dir(id)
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
	_, perr := os.Stat(filepath.Join(dir, "state", sessionParent))
	fresh := perr != nil // no parent yet: this start enrolls the session with a new grant
	if err := h.spawn(c, id, id, "holder.log", args); err != nil {
		return err
	}
	h.startRenewer(c, seat, id, fresh)
	return nil
}

// startExtra runs the session's holder for an extra audience (gateway, messaging) unless one already
// runs. It needs the grant (ensureGrant) and the session's parent from the ops holder's enrollment, on
// the same state dir.
func (h *Holder) startExtra(c Config, e extra, seat, id string) error {
	if _, err := os.Stat(c.extraGranted(e.name, id)); err != nil {
		return nil // never granted: nothing to hold
	}
	dir := c.dir(id)
	args := []string{"actor", "hold", "--url", c.WardenURL, "--credential", c.AgentCredential,
		"--sub", c.sub(seat, id), "--parent", c.AgentSub, "--display", seat + " session " + id + " (" + e.name + ")",
		"--state-dir", filepath.Join(dir, "state"), "--token-out", c.extraTokenFile(e.name, id),
		"--status-file", c.extraStatusFile(e.name, id),
		"--audience", e.audience(), "--scope", e.g.Scopes,
		"--purpose", "launched seat session " + seat + "/" + id + " (" + e.purpose + ")"}
	return h.spawn(c, extraKey(e.name, id), id, e.name+"-holder.log", args)
}

// ensureGrant files the session's own grant request for an extra audience, once (a marker in its
// state dir records it), with the session's parent credential that the ops holder enrolled.
func (h *Holder) ensureGrant(ctx context.Context, c Config, e extra, seat, id string) error {
	marker := c.extraGranted(e.name, id)
	if _, err := os.Stat(marker); err == nil {
		return nil
	}
	ttl := e.g.TTL
	if ttl == "" {
		ttl = "24h"
	}
	out, err := requestGrant(ctx, c, seat, id, grantSpec{name: e.name, audience: e.audience(), scopes: e.g.Scopes, ttl: ttl, purpose: e.purpose})
	if err != nil {
		return err
	}
	return os.WriteFile(marker, []byte(out+"\n"), 0o600)
}

// spawn starts a holder process under key unless one runs; its output goes to <dir>/<logName>.
func (h *Holder) spawn(c Config, key, id, logName string, args []string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.running == nil {
		h.running = map[string]*exec.Cmd{}
	}
	if _, live := h.running[key]; live {
		return nil
	}
	dir := c.dir(id)
	for _, d := range []string{filepath.Join(dir, "state"), filepath.Join(dir, "out")} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			return err
		}
	}
	logf, err := os.OpenFile(filepath.Join(dir, logName), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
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
	h.running[key] = cmd
	h.log().Info("ops token holder started", "session", id, "holder", key, "pid", cmd.Process.Pid)
	go func() {
		err := cmd.Wait()
		_ = logf.Close()
		h.mu.Lock()
		if h.running[key] == cmd {
			delete(h.running, key)
		}
		h.mu.Unlock()
		if err != nil {
			h.log().Warn("ops token holder exited", "session", id, "holder", key, "err", err)
		}
	}()
	return nil
}

// stop ends the session's holders: no more renewals. Tokens already issued expire on their own.
func (h *Holder) stop(c Config, id string) {
	h.stopRenewer(id)
	for _, key := range []string{id, extraKey("gateway", id), extraKey("messaging", id)} {
		h.mu.Lock()
		cmd := h.running[key]
		h.mu.Unlock()
		if cmd != nil && cmd.Process != nil {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
		}
	}
	_ = os.Remove(c.tokenFile(id))
	for _, name := range []string{"gateway", "messaging"} {
		_ = os.Remove(c.extraTokenFile(name, id))
	}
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
	for _, e := range c.extras() {
		if err := h.revokeExtra(ctx, c, e, seat, id); err != nil {
			return err
		}
	}
	return nil
}

// gatewayStatusFile is the gateway holder's status (identifiers only, like status.json).
func (c Config) gatewayStatusFile(id string) string { return c.extraStatusFile("gateway", id) }

// revokeExtra closes an extra holder's record after the ops revoke (CW-20261218-0045). The holders
// share the session's parent, so normally one credential family: the ops revoke already denied the
// token, and its status is marked revoked (with the time) without another Warden call. A token in a
// different family is revoked through Warden like the ops one.
func (h *Holder) revokeExtra(ctx context.Context, c Config, e extra, seat, id string) error {
	gwPath := c.extraStatusFile(e.name, id)
	gw, err := readStatus(gwPath)
	if err != nil || gw["state"] == "revoked" || gw["family"] == nil || gw["family"] == "" {
		return nil // no gateway token was ever issued, or it is already closed
	}
	ops, _ := readStatus(c.statusFile(id))
	if ops != nil && ops["state"] == "revoked" && ops["family"] == gw["family"] {
		gw["state"] = "revoked"
		gw["revoked_at"] = time.Now().UTC().Format(time.RFC3339)
		b, _ := json.Marshal(gw)
		tmp := gwPath + ".tmp"
		if err := os.WriteFile(tmp, append(b, '\n'), 0o600); err != nil {
			return err
		}
		return os.Rename(tmp, gwPath)
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, c.WardenCmd, "actor", "revoke", "--url", c.WardenURL, "--sub", c.sub(seat, id), //nolint:gosec // G204: the operator-configured warden CLI
		"--state-dir", filepath.Join(c.dir(id), "state"), "--status-file", gwPath)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("revoke session %s credentials: %w: %s", e.name, err, clip(strings.TrimSpace(string(out)), 300))
	}
	h.log().Info("session "+e.name+" credentials revoked", "session", id)
	return nil
}

func readStatus(path string) (map[string]any, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, err
	}
	return m, nil
}

func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
