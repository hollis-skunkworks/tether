package opsactor

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// Grant renewal (CW-20261218-0053 #32556). `warden actor hold` enrolls a session once, with a grant
// that lasts --grant-ttl (default 24h), and never asks again while the session's parent exists. A
// session that lives longer loses its tokens: on 18 December the PM's session lost Ops 24h after it
// started ("no live grant covers audience ops"). While a session's holder runs, the host renews each of
// its grants (ops, and gateway/messaging when granted) with the session's own self-request (`warden
// request --credential <state>/session.parent`, ground tier for session principals), the same path the
// gateway grant uses. The agent never sees the parent; only the host acts.

const (
	defaultGrantRenew = 12 * time.Hour
	defaultRenewCheck = 10 * time.Minute
)

// grantSpec is one grant the session holds, with its marker (mtime = last grant).
type grantSpec struct {
	name, audience, scopes, ttl, purpose string
}

func (c Config) grantRenew() time.Duration {
	if c.GrantRenew == "" {
		return defaultGrantRenew
	}
	d, err := time.ParseDuration(c.GrantRenew)
	if err != nil || d <= 0 {
		return defaultGrantRenew
	}
	return d
}

func (c Config) grantMarker(name, id string) string {
	return filepath.Join(c.dir(id), "state", name+".granted")
}

// grants are the session's grants: ops always, extras once they were granted (their marker exists).
func (c Config) grants(id string) []grantSpec {
	aud, scopes, ttl := c.Audience, c.Scopes, c.GrantTTL
	if aud == "" {
		aud = "ops"
	}
	if scopes == "" {
		scopes = "ops.read,ops.write" // warden actor hold's default
	}
	if ttl == "" {
		ttl = "24h"
	}
	out := []grantSpec{{name: "ops", audience: aud, scopes: scopes, ttl: ttl, purpose: "ops"}}
	for _, e := range c.extras() {
		if _, err := os.Stat(c.extraGranted(e.name, id)); err != nil {
			continue
		}
		t := e.g.TTL
		if t == "" {
			t = "24h"
		}
		out = append(out, grantSpec{name: e.name, audience: e.audience(), scopes: e.g.Scopes, ttl: t, purpose: e.purpose})
	}
	return out
}

// requestGrant files the session's own grant request with its parent credential.
func requestGrant(ctx context.Context, c Config, seat, id string, g grantSpec) (string, error) {
	parent := filepath.Join(c.dir(id), "state", sessionParent)
	if _, err := os.Stat(parent); err != nil {
		return "", fmt.Errorf("the session is not enrolled yet (%s): %w", sessionParent, err)
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, c.WardenCmd, "request", "--url", c.WardenURL, "--credential", parent, //nolint:gosec // G204: the operator-configured warden CLI
		"--audience", g.audience, "--scope", g.scopes, "--ttl", g.ttl,
		"--purpose", "launched seat session "+seat+"/"+id+" ("+g.purpose+")")
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("warden request: %w: %s", err, clip(strings.TrimSpace(string(out)), 300))
	}
	return clip(strings.TrimSpace(string(out)), 2000), nil
}

// renewDue renews every grant whose marker is missing or older than the renewal period. It returns
// how many it renewed.
func (h *Holder) renewDue(ctx context.Context, c Config, seat, id string, now time.Time) int {
	n := 0
	for _, g := range c.grants(id) {
		m := c.grantMarker(g.name, id)
		if fi, err := os.Stat(m); err == nil && now.Sub(fi.ModTime()) < c.grantRenew() {
			continue
		}
		out, err := requestGrant(ctx, c, seat, id, g)
		if err != nil {
			h.log().Warn("session grant not renewed; retrying at the next check", "session", id, "grant", g.name, "err", err)
			continue
		}
		if err := os.WriteFile(m, []byte(out+"\n"), 0o600); err != nil {
			h.log().Warn("grant renewed but its marker was not written", "session", id, "grant", g.name, "err", err)
			continue
		}
		h.log().Info("session grant renewed", "session", id, "grant", g.name)
		n++
	}
	return n
}

// startRenewer runs the session's renewal loop unless one runs. fresh says the session was enrolled by
// this start, so its ops grant is new: the marker is written without a request.
func (h *Holder) startRenewer(c Config, seat, id string, fresh bool) {
	if fresh {
		if _, err := os.Stat(c.grantMarker("ops", id)); err != nil {
			_ = os.WriteFile(c.grantMarker("ops", id), []byte("enrolled\n"), 0o600)
		}
	}
	h.mu.Lock()
	if h.renewers == nil {
		h.renewers = map[string]chan struct{}{}
	}
	if _, ok := h.renewers[id]; ok {
		h.mu.Unlock()
		return
	}
	stop := make(chan struct{})
	h.renewers[id] = stop
	h.mu.Unlock()
	every := h.RenewCheck
	if every <= 0 {
		every = defaultRenewCheck
	}
	go func() {
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			// A reattached or resumed session may be close to (or past) its grant's end: check at once.
			h.renewDue(context.Background(), c, seat, id, time.Now())
			select {
			case <-stop:
				return
			case <-t.C:
			}
		}
	}()
}

func (h *Holder) stopRenewer(id string) {
	h.mu.Lock()
	stop := h.renewers[id]
	delete(h.renewers, id)
	h.mu.Unlock()
	if stop != nil {
		close(stop)
	}
}
