package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hollis-labs/substrate/module"

	"github.com/hollis-skunkworks/tether/internal/host"
	"github.com/hollis-skunkworks/tether/internal/lifecycle"
)

const (
	opsWho      = "agent:ops/launcher"
	personalWho = "agent:personal/me"
)

// fakeWarden is a stand-in warden CLI: every call is logged, `actor hold` writes the token and status
// files and waits. No network, no credential.
func fakeWarden(t *testing.T, dir string) string {
	t.Helper()
	script := filepath.Join(dir, "warden")
	body := `#!/bin/sh
echo "$*" >> ` + filepath.Join(dir, "calls") + `
case "$1" in request) echo granted; exit 0;; esac
case "$2" in
revoke) exit 0;;
hold)
  while [ $# -gt 0 ]; do case "$1" in --token-out) T="$2";; --status-file) S="$2";; --state-dir) D="$2";; esac; shift; done
  [ -f "$D/session.parent" ] || echo parent > "$D/session.parent"
  echo tok > "$T"; echo '{"first_jti":"jti-1"}' > "$S"
  trap 'exit 0' TERM; while :; do sleep 0.1; done;;
esac
`
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	return script
}

func actorConfig(dir string) map[string]any {
	return map[string]any{
		"warden_cmd": filepath.Join(dir, "warden"), "warden_url": "https://warden.test", "agent_credential": "/x/agent.parent",
		"agent_sub": "agent:tether/test", "state_root": filepath.Join(dir, "root"), "ops_url": "https://ops.test/mcp",
	}
}

func calls(dir string) string {
	b, _ := os.ReadFile(filepath.Join(dir, "calls"))
	return string(b)
}

func bindingBlock(sharedHost bool, hooks map[string][]string) map[string]any {
	h := map[string]any{}
	for k, v := range hooks {
		ps := make([]any, len(v))
		for i, p := range v {
			ps[i] = p
		}
		h[k] = map[string]any{"principals": ps}
	}
	return map[string]any{"shared_host": sharedHost, "hooks": h}
}

func startBus(t *testing.T, cfg map[string]any) (*lifecycle.Bus, error) {
	t.Helper()
	saved, savedSel := opsActorSource, opsActorSelector
	opsActorSource, opsActorSelector = nil, nil
	t.Cleanup(func() { opsActorSource, opsActorSelector = saved, savedSel })
	return startLifecycle(&module.App{Config: cfg})
}

func waitUntil(t *testing.T, f func() bool) {
	t.Helper()
	for i := 0; i < 200; i++ {
		if f() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatal("condition not reached")
}

// Two authenticated consumers share one enabled host. Only the one bound to ops-actor gets an actor,
// token paths, lease inputs and revocation; the other is untouched through launch, reattach and close.
func TestTwoConsumersOnOneSharedHost(t *testing.T) {
	dir := t.TempDir()
	if _, err := os.Stat(fakeWarden(t, dir)); err != nil {
		t.Fatal(err)
	}
	cfg := map[string]any{
		"ops_actor":          actorConfig(dir),
		"lifecycle_bindings": bindingBlock(true, map[string][]string{"ops-actor": {opsWho}}),
	}
	bus, err := startBus(t, cfg)
	if err != nil {
		t.Fatal(err)
	}
	// A personal integration, independently bound to the other consumer, on the same bus.
	var mu sync.Mutex
	var personalSeen []string
	personalSel := func(s lifecycle.Subject) bool { return s.Principal == personalWho }
	bus.SubscribeFor("personal", lifecycle.SubscriberFunc(func(_ context.Context, e lifecycle.Event) error {
		mu.Lock()
		personalSeen = append(personalSeen, e.Session+":"+string(e.Kind))
		mu.Unlock()
		return nil
	}), personalSel)

	ctx := context.Background()
	sessions := []struct{ id, who string }{{"ops1", opsWho}, {"per1", personalWho}, {"anon1", ""}, {"owner1", ""}}
	envs := map[string]map[string]string{}
	for _, s := range sessions {
		envs[s.id] = bus.PreStart(ctx, lifecycle.PreStart{Session: s.id, Seat: "worker", Principal: s.who,
			Context: map[string]string{"principal": opsWho, "seat": "ops-lead"}}) // caller labels grant nothing
	}
	if envs["ops1"]["OPS_TOKEN_FILE"] == "" {
		t.Fatalf("ops launch got no token path: %v", envs["ops1"])
	}
	for _, id := range []string{"per1", "anon1", "owner1"} {
		if len(envs[id]) != 0 {
			t.Fatalf("%s received hook env %v", id, envs[id])
		}
	}
	for _, s := range sessions {
		inc := time.Unix(10, 0)
		bus.Emit(lifecycle.Event{Kind: lifecycle.Started, Session: s.id, Seat: "worker", Principal: s.who, Incarnation: inc})
		bus.Emit(lifecycle.Event{Kind: lifecycle.Detached, Session: s.id, Seat: "worker", Principal: s.who, Incarnation: inc})
		bus.Emit(lifecycle.Event{Kind: lifecycle.Reattached, Session: s.id, Seat: "worker", Principal: s.who, Incarnation: inc})
		bus.Emit(lifecycle.Event{Kind: lifecycle.Exited, Session: s.id, Seat: "worker", Principal: s.who, Incarnation: inc, Reason: lifecycle.ReasonStop})
		bus.Emit(lifecycle.Event{Kind: lifecycle.Closed, Session: s.id, Seat: "worker", Principal: s.who, Incarnation: inc, Reason: lifecycle.ReasonClosed, Actor: "system"})
	}
	bus.Close(5 * time.Second)

	got := calls(dir)
	if !strings.Contains(got, "--sub session:tether/worker/ops1 ") || !strings.Contains(got, "actor revoke") {
		t.Fatalf("ops session not enrolled/revoked: %s", got)
	}
	for _, id := range []string{"per1", "anon1", "owner1"} {
		if strings.Contains(got, "/"+id+" ") || strings.Contains(got, "/"+id+"/") {
			t.Fatalf("%s reached warden: %s", id, got)
		}
		if _, err := os.Stat(filepath.Join(dir, "root", "actors", id)); !os.IsNotExist(err) {
			t.Fatalf("%s has an actor dir", id)
		}
	}
	if n := strings.Count(got, "actor revoke"); n != 1 {
		t.Fatalf("revokes: %d\n%s", n, got)
	}
	for _, l := range strings.Split(got, "\n") { // every warden call is about the bound session only
		if l != "" && !strings.Contains(l, "/ops1") {
			t.Fatalf("warden call outside the bound session: %s", l)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	for _, s := range personalSeen {
		if !strings.HasPrefix(s, "per1:") {
			t.Fatalf("personal integration saw %s", s)
		}
	}
	if len(personalSeen) != 5 {
		t.Fatalf("personal events: %v", personalSeen)
	}
}

func TestBindingFailSafeAndCompatibility(t *testing.T) {
	t.Setenv("SUBSTRATE_CONFIG", "") // no config file unless a case below writes one
	dir := t.TempDir()
	actor := actorConfig(dir)
	fakeWarden(t, dir)
	subj := lifecycle.Subject{Session: "s", Seat: "x", Principal: opsWho}

	// Disabled/default: no block, everything selected (dedicated host).
	sel, err := hookSelector(&module.App{Config: map[string]any{}}, "ops-actor", true)
	if err != nil || sel != nil {
		t.Fatalf("default: %v %v", sel, err)
	}
	// Block present, hook unlisted: selects nothing.
	sel, err = hookSelector(&module.App{Config: map[string]any{"lifecycle_bindings": bindingBlock(false, map[string][]string{"ops-close": {opsWho}})}}, "ops-actor", true)
	if err != nil || sel == nil || sel(subj) {
		t.Fatalf("unlisted hook selected: %v", err)
	}
	// shared_host with an enabled, unlisted hook is a start error.
	if _, err := startBus(t, map[string]any{"ops_actor": actor, "lifecycle_bindings": bindingBlock(true, map[string][]string{"ops-close": {opsWho}})}); err == nil {
		t.Fatal("shared host started with an unbound ops_actor")
	}
	// Invalid bindings never start, even with no hook enabled.
	for name, blk := range map[string]map[string]any{
		"unknown hook":  bindingBlock(false, map[string][]string{"nope": {opsWho}}),
		"empty list":    bindingBlock(false, map[string][]string{"ops-actor": {}}),
		"wildcard":      bindingBlock(false, map[string][]string{"ops-actor": {"*"}}),
		"anonymous":     bindingBlock(false, map[string][]string{"ops-actor": {"anonymous"}}),
		"unknown field": {"hooks": map[string]any{}, "bogus": 1},
	} {
		if _, err := startBus(t, map[string]any{"lifecycle_bindings": blk}); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	// A null block (JSON null, or YAML "lifecycle_bindings:" with no value) is malformed, never "absent":
	// absent selects everything, so treating null as absent would fail open (CW-20261227-0030 F2).
	for name, cfg := range map[string]map[string]any{
		"null, no hook":   {"lifecycle_bindings": nil},
		"null, ops_actor": {"ops_actor": actor, "lifecycle_bindings": nil},
	} {
		if _, err := startBus(t, cfg); err == nil || !strings.Contains(err.Error(), "lifecycle_bindings") {
			t.Errorf("%s: started (err %v)", name, err)
		}
	}
	if sel, err := hookSelector(&module.App{Config: map[string]any{"lifecycle_bindings": nil}}, "ops-actor", true); err == nil {
		t.Fatalf("null block selected %v", sel)
	}
	// Through a config file Substrate drops a null top-level key before Tether sees it, so the file is checked.
	for name, text := range map[string]string{
		"json null":         `{"tether": {}, "lifecycle_bindings": null}`,
		"yaml bare key":     "tether: {}\nlifecycle_bindings:\n",
		"yaml mis-indented": "lifecycle_bindings:\nshared_host: true\nhooks:\n  ops-actor:\n    principals: [\"" + opsWho + "\"]\n",
	} {
		f := filepath.Join(t.TempDir(), "tether.yaml")
		if err := os.WriteFile(f, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("SUBSTRATE_CONFIG", f)
		if _, err := startBus(t, map[string]any{"ops_actor": actor}); err == nil || !strings.Contains(err.Error(), "lifecycle_bindings is null") {
			t.Errorf("%s: started (err %v)", name, err)
		}
	}
	f := filepath.Join(t.TempDir(), "tether.yaml")
	if err := os.WriteFile(f, []byte(`{"tether": {}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SUBSTRATE_CONFIG", f) // a file without the key: the default stands
	if _, err := startBus(t, map[string]any{}); err != nil {
		t.Fatalf("absent block refused: %v", err)
	}
	// A principal-less session is never selected by a binding.
	sel, _ = hookSelector(&module.App{Config: map[string]any{"lifecycle_bindings": bindingBlock(false, map[string][]string{"ops-actor": {opsWho}})}}, "ops-actor", true)
	if sel(lifecycle.Subject{Session: "s"}) || !sel(subj) || sel(lifecycle.Subject{Principal: personalWho}) {
		t.Fatal("selection wrong")
	}
	// Rollback: remove the block and the default (everything) returns.
	bus, err := startBus(t, map[string]any{"ops_actor": actor})
	if err != nil {
		t.Fatal(err)
	}
	if env := bus.PreStart(context.Background(), lifecycle.PreStart{Session: "legacy1", Seat: "worker"}); env["OPS_TOKEN_FILE"] == "" {
		t.Fatalf("legacy dedicated-host behaviour lost: %v", env)
	}
	bus.Emit(lifecycle.Event{Kind: lifecycle.Closed, Session: "legacy1", Seat: "worker", Incarnation: time.Unix(1, 0)})
	bus.Close(5 * time.Second)
	waitUntil(t, func() bool { return strings.Contains(calls(dir), "actor revoke") })
}

// Lease renewal inputs are limited to the sessions the hook is bound to.
func TestLeaseAndMailboxTargetsAreBound(t *testing.T) {
	sts := []host.Status{
		{Record: host.Record{ID: "ops1", Seat: "ops-lead", Principal: opsWho}, ActiveRun: "r1"},
		{Record: host.Record{ID: "per1", Seat: "ops-lead", Principal: personalWho}, ActiveRun: "r2"},
		{Record: host.Record{ID: "own1", Seat: "ops-lead"}, ActiveRun: "r3", PID: 5},
	}
	sel := func(s lifecycle.Subject) bool { return s.Principal == opsWho }
	got := leaseTargets(selectedStatuses(sts, sel), map[string]bool{"ops-lead": true})
	if len(got) != 1 || got[0] != "ops1" {
		t.Fatalf("targets: %v", got)
	}
	if all := leaseTargets(selectedStatuses(sts, nil), nil); len(all) != 3 {
		t.Fatalf("nil selector must keep everything: %v", all)
	}
	both := both(sel, func(s lifecycle.Subject) bool { return s.Session != "ops1" })
	if both(lifecycle.Subject{Session: "ops1", Principal: opsWho}) {
		t.Fatal("intersection")
	}
}

func TestConsumerHookSelection(t *testing.T) {
	for _, mode := range []string{"log", "filter", "enforce"} {
		for _, consumer := range []string{"ops", "tachyon", ""} {
			t.Run(mode+"/"+consumer, func(t *testing.T) {
				app := &module.App{Config: map[string]any{"tether": map[string]any{"consumer_guard": mode}}}
				for _, name := range []string{"ops-actor", "ops-close", "ops-lease", "mailbox", "session-mcp"} {
					sel, err := hookSelector(app, name, true)
					if err != nil {
						t.Fatal(err)
					}
					if got, want := sel(lifecycle.Subject{Consumer: consumer}), consumer != "tachyon"; got != want {
						t.Fatalf("%s got %v want %v", name, got, want)
					}
				}
			})
		}
	}
	for _, mode := range []string{"", "off"} {
		sel, err := hookSelector(&module.App{Config: map[string]any{"tether": map[string]any{"consumer_guard": mode}}}, "ops-actor", true)
		if err != nil || sel != nil {
			t.Fatalf("off mode %q: selector %v error %v", mode, sel != nil, err)
		}
	}
	app := &module.App{Config: map[string]any{"tether": map[string]any{"consumer_guard": "log", "lifecycle_consumer": "custom"}}}
	sel, err := hookSelector(app, "ops-actor", true)
	if err != nil || !sel(lifecycle.Subject{Consumer: "custom"}) || sel(lifecycle.Subject{Consumer: "ops"}) {
		t.Fatalf("custom consumer: %v", err)
	}
	app.Config["lifecycle_bindings"] = bindingBlock(false, map[string][]string{"ops-actor": {opsWho}})
	sel, err = hookSelector(app, "ops-actor", true)
	if err != nil || !sel(lifecycle.Subject{Principal: opsWho, Consumer: "tachyon"}) || sel(lifecycle.Subject{Principal: personalWho, Consumer: "custom"}) {
		t.Fatalf("bindings precedence: %v", err)
	}
}

func TestConsumerSelectionCarriesThroughBus(t *testing.T) {
	app := &module.App{Config: map[string]any{"tether": map[string]any{"consumer_guard": "log"}}}
	sel, err := hookSelector(app, "ops-actor", true)
	if err != nil {
		t.Fatal(err)
	}
	bus := lifecycle.New(lifecycle.Options{})
	defer bus.Close(time.Second)
	bus.AddPreStartFor("actor", lifecycle.PreStartFunc(func(context.Context, lifecycle.PreStart) (map[string]string, error) {
		return map[string]string{"OPS_TEST": "yes"}, nil
	}), sel)
	seen := make(chan string, 3)
	bus.SubscribeFor("lease", lifecycle.SubscriberFunc(func(_ context.Context, e lifecycle.Event) error { seen <- e.Session; return nil }), sel, lifecycle.Started)
	for _, c := range []string{"ops", "tachyon", ""} {
		bus.Emit(lifecycle.Event{Kind: lifecycle.Started, Session: "event-" + c, Context: map[string]string{"consumer": c}})
		env := bus.PreStart(context.Background(), lifecycle.PreStart{Session: "s", Context: map[string]string{"consumer": c}})
		if got, want := env["OPS_TEST"] == "yes", c != "tachyon"; got != want {
			t.Fatalf("%q: %v", c, env)
		}
	}
	for _, want := range []string{"event-ops", "event-"} {
		select {
		case got := <-seen:
			if got != want {
				t.Fatalf("event %q, want %q", got, want)
			}
		case <-time.After(time.Second):
			t.Fatalf("missing %s", want)
		}
	}
	select {
	case got := <-seen:
		t.Fatalf("unexpected event %q", got)
	default:
	}
}
