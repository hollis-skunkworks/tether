package main

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"

	"github.com/hollis-labs/substrate/module"
)

func TestParseAllowedPeers(t *testing.T) {
	got, err := parseAllowedPeers([]string{"100.112.71.40", "100.64.0.0/10", "fd7a:115c:a1e0::/48", "::1", "10.1.2.3/8", " 192.0.2.7 ", "::ffff:192.0.2.9"})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"100.112.71.40/32", "100.64.0.0/10", "fd7a:115c:a1e0::/48", "::1/128", "10.0.0.0/8", "192.0.2.7/32", "192.0.2.9/32"}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i].String() != want[i] {
			t.Errorf("entry %d: got %s, want %s", i, got[i], want[i])
		}
	}
	if got, err := parseAllowedPeers(nil); err != nil || len(got) != 0 {
		t.Fatalf("empty: %v %v", got, err)
	}
	for _, bad := range []string{"", "not-an-ip", "100.112.71.40/33", "100.112.71/24", "fe80::1%eth0", "::1/129", "host.ts.net", "100.112.71.40:8790"} {
		if _, err := parseAllowedPeers([]string{"100.64.0.1", bad}); err == nil || !strings.Contains(err.Error(), "allowed_peers") {
			t.Errorf("%q must be refused, got %v", bad, err)
		}
	}
}

func TestPeerAllowed(t *testing.T) {
	prefixes, err := parseAllowedPeers([]string{"100.112.71.40", "fd7a:115c:a1e0::/48", "10.0.0.0/8"})
	if err != nil {
		t.Fatal(err)
	}
	for remote, want := range map[string]bool{
		"100.112.71.40:51234":              true,
		"100.112.71.41:51234":              false,
		"[::ffff:100.112.71.40]:1":         true, // IPv4-mapped peer on a dual-stack listener
		"[fd7a:115c:a1e0:ab12::1]:443":     true,
		"[fd7a:115c:a1e1::1]:443":          false,
		"[fe80::1%eth0]:80":                false,
		"10.200.3.4:80":                    true,
		"127.0.0.1:80":                     false,
		"[::1]:80":                         false,
		"100.112.71.40":                    false, // no port: not a TCP peer address, refused
		"":                                 false,
		"@":                                false,
		"garbage":                          false,
		"[fd7a:115c:a1e0::1%tailscale0]:8": true,
	} {
		if _, got := peerAllowed(prefixes, remote); got != want {
			t.Errorf("%q: got %v, want %v", remote, got, want)
		}
	}
}

func TestAllowPeersMiddleware(t *testing.T) {
	prefixes, err := parseAllowedPeers([]string{"100.112.71.40"})
	if err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	called := 0
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called++
		w.WriteHeader(http.StatusTeapot)
	})
	h := allowPeers(prefixes, logger, next)

	// An allowed peer reaches the next handler.
	req := httptest.NewRequest(http.MethodGet, "/launch/v1/seats", nil)
	req.RemoteAddr = "100.112.71.40:40000"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusTeapot || called != 1 {
		t.Fatalf("allowed peer: code %d, called %d", rec.Code, called)
	}
	if logs.Len() != 0 {
		t.Fatalf("an allowed peer must not be logged: %s", logs.String())
	}

	// A refused peer gets 403 peer_not_allowed, whatever it sends, and the next handler never runs.
	req = httptest.NewRequest(http.MethodPost, "/launch/v1/seats/worker/sessions?x=1", strings.NewReader("{}"))
	req.RemoteAddr = "100.99.1.2:40000"
	req.Header.Set("Authorization", "Bearer SECRET-KEY")
	req.Header.Set("X-Forwarded-For", "100.112.71.40")
	req.Header.Set("X-Real-IP", "100.112.71.40")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden || called != 1 {
		t.Fatalf("refused peer: code %d, called %d", rec.Code, called)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("content type %q", ct)
	}
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || body["code"] != "peer_not_allowed" || body["message"] == "" {
		t.Fatalf("body %s: %v", rec.Body.String(), err)
	}
	line := logs.String()
	if strings.Count(line, "\n") != 1 || !strings.Contains(line, "peer=100.99.1.2") || !strings.Contains(line, "path=/launch/v1/seats/worker/sessions") {
		t.Errorf("log line: %q", line)
	}
	for _, banned := range []string{"SECRET-KEY", "Bearer", "x=1", "40000"} {
		if strings.Contains(line, banned) {
			t.Errorf("log line carries %q: %q", banned, line)
		}
	}

	// An empty list is no restriction: the handler is returned unchanged.
	called = 0
	open := allowPeers(nil, logger, next)
	req = httptest.NewRequest(http.MethodGet, "/presence/v1/sessions", nil)
	req.RemoteAddr = "203.0.113.5:1234"
	rec = httptest.NewRecorder()
	open.ServeHTTP(rec, req)
	if rec.Code != http.StatusTeapot || called != 1 {
		t.Fatalf("empty list: code %d, called %d", rec.Code, called)
	}
}

func TestAllowedPeersSetting(t *testing.T) {
	base := func(peers any) *module.App {
		tc := map[string]any{"boot_root": "/b", "root": "/r", "owner": "o"}
		if peers != nil {
			tc["allowed_peers"] = peers
		}
		return &module.App{Config: map[string]any{"tether": tc}}
	}
	cfg, err := readSettings(base(nil))
	if err != nil || len(cfg.allowedPeers) != 0 {
		t.Fatalf("default must be empty: %v %v", cfg.allowedPeers, err)
	}
	cfg, err = readSettings(base([]any{"100.112.71.40", "fd7a:115c:a1e0::/48"}))
	if err != nil || len(cfg.allowedPeers) != 2 || cfg.allowedPeers[0] != netip.MustParsePrefix("100.112.71.40/32") {
		t.Fatalf("peers: %v %v", cfg.allowedPeers, err)
	}
	if _, err := readSettings(base([]any{"100.112.71.40", "nope"})); err == nil || !strings.Contains(err.Error(), `allowed_peers entry "nope"`) {
		t.Fatalf("an invalid entry must be refused: %v", err)
	}
}
