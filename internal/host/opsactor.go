package host

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Ops actor credentials (Warden docs/actor-access-renewal.md, "Keep credentials outside the model").
// Ported from seat-host#37 for Tether v2 (system-alignment S12, plan section 1, items 1 to 5).
//
// When <root>/ops-actor.json exists, each session the host starts gets a trusted holder beside it:
// `warden actor hold`, a child of this host (not of the agent), that enrolls the session principal under
// the host's own Warden agent, keeps the session's rotating parent credential in <root>/actors/<id>/state,
// and keeps <root>/actors/<id>/out/ops.token holding a live aud=ops token (15 minutes, renewed at two thirds
// of its life). The agent gets only OPS_TOKEN_FILE, the path. Its status file records first_jti, the token
// id the Registry correlation keeps as token_jti. The file is read at every session start, so the feature
// is switched on or off without a restart: remove the file and no new holder starts.
//
// Stopping or crashing the agent stops its holder (no more tokens; the last one expires within 15 minutes).
// Closing the session (archive) revokes its credential family. The session id is assigned before the hook runs,
// and OpenSession starts the holder first, so the open answer can carry token_jti (the holder's first token id). A host restart restarts the holders of reattached
// sessions from their state on disk.

// OpsActorConfig is <root>/ops-actor.json. Credential values are never in it, only file paths.
type OpsActorConfig struct {
	WardenCmd string `json:"warden_cmd"` // the warden CLI
	WardenURL string `json:"warden_url"`
	// AgentCredential is the host's Warden agent parent credential file; AgentSub its sub.
	AgentCredential string `json:"agent_credential"`
	AgentSub        string `json:"agent_sub"`
	// SessionPrefix names session principals: session:<prefix>/<seat>/<id> (default tether).
	SessionPrefix string `json:"session_prefix,omitempty"`
	Audience      string `json:"audience,omitempty"` // default ops
	Scopes        string `json:"scopes,omitempty"`   // default ops.read,ops.write
	GrantTTL      string `json:"grant_ttl,omitempty"`
	// OpsURL is exported to the agent as OPS_URL when set: where its Ops client posts.
	OpsURL string `json:"ops_url,omitempty"`
}

// opsActorFirstTokenWait is how long a launch waits for the holder's first token (never fatal).
const opsActorFirstTokenWait = 20 * time.Second

type opsActors struct {
	mu      sync.Mutex
	running map[string]*exec.Cmd
}

func (h *Host) opsActorConfig() (OpsActorConfig, bool) {
	var c OpsActorConfig
	b, err := os.ReadFile(filepath.Join(h.cfg.Root, "ops-actor.json"))
	if err != nil {
		return c, false
	}
	if err := json.Unmarshal(b, &c); err != nil {
		h.log.Warn("ops-actor.json unreadable; sessions start without an ops token", "err", err)
		return c, false
	}
	if c.WardenCmd == "" || c.WardenURL == "" || c.AgentCredential == "" || c.AgentSub == "" {
		h.log.Warn("ops-actor.json incomplete (warden_cmd, warden_url, agent_credential, agent_sub); sessions start without an ops token")
		return c, false
	}
	return c, true
}

func (h *Host) actorDir(id string) string { return filepath.Join(h.cfg.Root, "actors", id) }

// ActorTokenFile and ActorStatusFile are where a session's holder keeps its token and status.
func (h *Host) ActorTokenFile(id string) string {
	return filepath.Join(h.actorDir(id), "out", "ops.token")
}
func (h *Host) ActorStatusFile(id string) string {
	return filepath.Join(h.actorDir(id), "out", "status.json")
}

func (c OpsActorConfig) sub(seat, id string) string {
	p := c.SessionPrefix
	if p == "" {
		p = "tether"
	}
	return "session:" + p + "/" + seat + "/" + id
}

// startOpsActor starts the session's holder if the feature is on and none runs. It waits up to wait for
// the first token, so an agent that starts straight after finds one. It never fails the launch.
// It returns the environment entries for the agent.
func (h *Host) startOpsActor(seat, id string, wait time.Duration) []string {
	c, ok := h.opsActorConfig()
	if !ok {
		return nil
	}
	token := h.ActorTokenFile(id)
	h.ops.mu.Lock()
	if h.ops.running == nil {
		h.ops.running = map[string]*exec.Cmd{}
	}
	if _, live := h.ops.running[id]; !live {
		if err := h.spawnHolder(c, seat, id); err != nil {
			h.ops.mu.Unlock()
			h.log.Warn("ops token holder did not start; the session runs without an ops token", "session", id, "err", err)
			return nil
		}
	}
	h.ops.mu.Unlock()
	deadline := time.Now().Add(wait)
	for {
		if fi, err := os.Stat(token); err == nil && fi.Size() > 0 {
			break
		}
		if time.Now().After(deadline) {
			h.log.Warn("no ops token yet; the holder keeps trying", "session", id)
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	env := []string{"OPS_TOKEN_FILE=" + token, "OPS_TOKEN_STATUS_FILE=" + h.ActorStatusFile(id)}
	if c.OpsURL != "" {
		env = append(env, "OPS_URL="+c.OpsURL)
	}
	return env
}

// spawnHolder runs `warden actor hold`. Call with h.ops.mu held.
func (h *Host) spawnHolder(c OpsActorConfig, seat, id string) error {
	dir := h.actorDir(id)
	if err := os.MkdirAll(filepath.Join(dir, "state"), 0o700); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Join(dir, "out"), 0o700); err != nil {
		return err
	}
	args := []string{"actor", "hold", "--url", c.WardenURL, "--credential", c.AgentCredential,
		"--sub", c.sub(seat, id), "--parent", c.AgentSub, "--display", seat + " session " + id,
		"--state-dir", filepath.Join(dir, "state"), "--token-out", h.ActorTokenFile(id), "--status-file", h.ActorStatusFile(id),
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
		return err
	}
	h.ops.running[id] = cmd
	h.log.Info("ops token holder started", "session", id, "pid", cmd.Process.Pid)
	go func() {
		err := cmd.Wait()
		_ = logf.Close()
		h.ops.mu.Lock()
		if h.ops.running[id] == cmd {
			delete(h.ops.running, id)
		}
		h.ops.mu.Unlock()
		if err != nil && !h.closing.Load() {
			h.log.Warn("ops token holder exited", "session", id, "err", err)
		}
	}()
	return nil
}

// stopOpsActor stops a session's holder: no more renewals. The token already issued expires on its own.
func (h *Host) stopOpsActor(id string) {
	h.ops.mu.Lock()
	cmd := h.ops.running[id]
	h.ops.mu.Unlock()
	if cmd != nil && cmd.Process != nil {
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
	}
	_ = os.Remove(h.ActorTokenFile(id))
}

// revokeOpsActor ends a closed session's credentials for good: its holder stops and Warden revokes the
// credential family, which denies every token it minted. Best effort, logged.
func (h *Host) revokeOpsActor(seat, id string) {
	c, ok := h.opsActorConfig()
	if !ok {
		return
	}
	h.stopOpsActor(id)
	if _, err := os.Stat(h.ActorStatusFile(id)); err != nil {
		return // never issued
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, c.WardenCmd, "actor", "revoke", "--url", c.WardenURL, "--sub", c.sub(seat, id), //nolint:gosec // G204: the operator-configured warden CLI
		"--state-dir", filepath.Join(h.actorDir(id), "state"), "--status-file", h.ActorStatusFile(id))
	if out, err := cmd.CombinedOutput(); err != nil {
		h.log.Warn("could not revoke the session's ops credentials", "session", id, "err", err, "output", clip(strings.TrimSpace(string(out)), 300))
		return
	}
	h.log.Info("session ops credentials revoked", "session", id)
}

// stopAllOpsActors is for host shutdown: holders are children of this process and stop with it. Nothing is
// revoked; the next host restarts the holders of reattached sessions.
func (h *Host) stopAllOpsActors() {
	h.ops.mu.Lock()
	defer h.ops.mu.Unlock()
	for id, cmd := range h.ops.running {
		if cmd.Process != nil {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
		}
		delete(h.ops.running, id)
	}
}

func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

// ActorFirstJTI is the id of the first Ops token the session's holder issued: an identifier, never a
// credential. Empty when the session has no holder or none has issued yet. It is returned by the open call
// so Ops can write it on the Registry correlation as token_jti.
func (h *Host) ActorFirstJTI(id string) string {
	b, err := os.ReadFile(h.ActorStatusFile(id))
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
