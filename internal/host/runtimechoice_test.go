package host

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	chat "github.com/hollis-labs/libs/agent/chat"
	"github.com/hollis-labs/libs/agent/chat/sqlitestore"

	"github.com/hollis-skunkworks/tether/internal/seats"
)

type choiceEnv struct{ boot, root, options string }

// writeChoiceSeat is a seat that runs on two providers. Only claude has the credential.
func (e choiceEnv) writeChoiceSeat(t *testing.T, id, shape string, runtimes []map[string]any) {
	t.Helper()
	dir := filepath.Join(e.boot, id)
	secret := filepath.Join(e.boot, "claude-token")
	if err := errors.Join(os.MkdirAll(dir, 0o755), os.WriteFile(secret, []byte("SECRET\n"), 0o600)); err != nil {
		t.Fatal(err)
	}
	if runtimes == nil {
		runtimes = []map[string]any{
			{"id": "claude", "label": "Claude", "adapter": "claude", "model": "opus", "models": []string{"sonnet", "refused-model"}, "effort": "high",
				"efforts": []string{"low", "refused-effort"}, "permission_mode": "bypassPermissions", "env_files": map[string]string{"CLAUDE_ONLY": secret}},
			{"id": "codex", "label": "Codex", "adapter": "codex", "model": "gpt", "effort": "medium", "permission_mode": "agent-full-access"},
		}
	}
	b, _ := json.Marshal(map[string]any{"schema": "seat-launch/0", "seat": id, "shape": shape,
		"env": map[string]string{"SEATHOST_FAKE_ACP": "1", "SEATHOST_FAKE_OPTIONS": e.options}, "runtime_choices": runtimes})
	if err := os.WriteFile(filepath.Join(dir, "launch.json"), b, 0o644); err != nil {
		t.Fatal(err)
	}
}

func (e choiceEnv) host(t *testing.T) liveHost {
	t.Helper()
	fake := []string{os.Args[0], "-test.run=^$"}
	h, err := New(Config{BootRoot: e.boot, Root: e.root, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Adapters: map[string][]string{"claude": append([]string{"/usr/bin/env", "FAKE_PROVIDER=claude:"}, fake...), "codex": append([]string{"/usr/bin/env", "FAKE_PROVIDER=codex:"}, fake...)}})
	if err != nil {
		t.Fatal(err)
	}
	st, err := sqlitestore.Open(context.Background(), filepath.Join(e.root, "data", "chat.db"))
	if err != nil {
		t.Fatal(err)
	}
	svc, err := chat.NewService(chat.Config{Agents: h.Agents, Log: st, Control: h.Control(st)})
	if err != nil {
		t.Fatal(err)
	}
	h.SetService(svc)
	l := liveHost{h, svc, st}
	t.Cleanup(l.stop)
	return l
}

func (e choiceEnv) sent() string {
	b, _ := os.ReadFile(e.options)
	_ = os.Remove(e.options)
	return string(b)
}

func newChoiceEnv(t *testing.T) choiceEnv {
	e := choiceEnv{t.TempDir(), t.TempDir(), filepath.Join(t.TempDir(), "options")}
	e.writeChoiceSeat(t, "expert", "concurrent", nil)
	return e
}

// prepared opens without starting, so each test decides when the agent runs.
func prepared(t *testing.T, h *Host, c *seats.Choice) Status {
	t.Helper()
	st, err := h.OpenSessionWith(context.Background(), "expert", LaunchOpts{Choice: c, HoldStart: true})
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func TestChosenRuntimeReachesTheAgentAndStays(t *testing.T) {
	e := newChoiceEnv(t)
	l := e.host(t)
	h := l.h
	def, sonnet, codex := prepared(t, h, nil), prepared(t, h, &seats.Choice{Model: "sonnet", Effort: "low"}), prepared(t, h, &seats.Choice{Runtime: "codex"})
	check := func(h *Host, id, want string, mode string) {
		t.Helper()
		if _, err := h.Start(id); err != nil {
			t.Fatal(err)
		}
		got := e.sent()
		for _, w := range []string{want, mode} {
			if !strings.Contains(got, w) {
				t.Errorf("%s: want %q in\n%s", id, w, got)
			}
		}
	}
	check(h, def.ID, "claude:model=opus env=SECRET\nclaude:effort=high", "=bypassPermissions")
	check(h, sonnet.ID, "claude:model=sonnet env=SECRET\nclaude:effort=low", "=bypassPermissions")
	check(h, codex.ID, "codex:model=gpt env=\ncodex:reasoning_effort=medium env=\n", "=agent-full-access")

	// The default moves to codex and the host restarts: open sessions stay where they were.
	l.stop()
	e.writeChoiceSeat(t, "expert", "concurrent", []map[string]any{
		{"id": "codex", "adapter": "codex", "model": "gpt-next"}, {"id": "claude", "adapter": "claude", "model": "opus-next"}})
	l = e.host(t)
	h = l.h
	check(h, def.ID, "claude:model=opus env=", "claude:effort=high")
	check(h, sonnet.ID, "claude:model=sonnet env=", "claude:effort=low")
	if fresh := prepared(t, h, nil); *fresh.Choice != (seats.Choice{Runtime: "codex", Model: "gpt-next"}) {
		t.Errorf("new session: %+v", fresh.Choice)
	}

	// The provider goes: the session says so and does not run on another one.
	l.stop()
	e.writeChoiceSeat(t, "expert", "concurrent", []map[string]any{{"id": "codex", "adapter": "codex", "model": "gpt-next"}})
	l = e.host(t)
	h = l.h
	if _, err := h.Start(def.ID); err == nil || !strings.Contains(err.Error(), `"claude"`) || e.sent() != "" {
		t.Errorf("a session of a removed runtime: %v", err)
	}
}

// A session from before the seat listed runtimes gets the default, on claude too, and then keeps it.
func TestOlderSessionTakesTheDefaultModel(t *testing.T) {
	e := newChoiceEnv(t)
	writeSeat(t, e.boot, "expert", "concurrent")
	l := e.host(t)
	old := prepared(t, l.h, nil)
	if old.Choice != nil {
		t.Fatalf("a seat without runtimes recorded %+v", old.Choice)
	}
	l.stop()
	e.writeChoiceSeat(t, "expert", "concurrent", nil)
	got, err := e.host(t).h.Start(old.ID)
	if err != nil || got.Choice == nil || *got.Choice != (seats.Choice{Runtime: "claude", Model: "opus", Effort: "high"}) {
		t.Fatalf("%v %+v", err, got.Choice)
	}
	if sent := e.sent(); !strings.Contains(sent, "claude:model=opus") {
		t.Errorf("sent %s", sent)
	}
}

func TestRefusedModelFailsAndRefusedEffortIsNotReported(t *testing.T) {
	e := newChoiceEnv(t)
	h := e.host(t).h
	st := prepared(t, h, &seats.Choice{Model: "refused-model"})
	if got, err := h.Start(st.ID); err == nil || !strings.Contains(err.Error(), "refused-model is not available") || got.PID != 0 {
		t.Errorf("refused model: %v %+v", err, got.State)
	}
	st = prepared(t, h, &seats.Choice{Effort: "refused-effort"})
	got, err := h.Start(st.ID)
	if err != nil || got.Choice.Effort != "" || got.Choice.Model != "opus" {
		t.Errorf("refused effort: %v %+v", err, got.Choice)
	}
}

func TestOpenChatWithAChoiceOverHTTP(t *testing.T) {
	e := newChoiceEnv(t)
	e.writeChoiceSeat(t, "steady", "continuity", nil)
	writeSeat(t, e.boot, "plain", "concurrent")
	mux := e.host(t).h.SessionHandler(http.NotFoundHandler())
	post := func(seat, body string) (int, map[string]any) {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("POST", "/seats/"+seat+"/sessions", strings.NewReader(body)))
		var v map[string]any
		_ = json.Unmarshal(w.Body.Bytes(), &v)
		return w.Code, v
	}
	for body, model := range map[string]string{"": "opus", `{"surface_mcp":"x"}`: "opus", `{"runtime":"codex"}`: "gpt", `{"runtime":"claude","model":"sonnet"}`: "sonnet"} {
		code, v := post("expert", body)
		if c, _ := v["choice"].(map[string]any); code != 200 || c["model"] != model {
			t.Errorf("%q: %d %v", body, code, v)
		}
	}
	for _, c := range [][2]string{{"expert", `{"runtime":"agy"}`}, {"expert", `{"model":"gpt"}`}, {"expert", `{"effort":"max"}`}, {"expert", `{`},
		{"plain", `{"model":"sonnet"}`}, {"steady", `{"runtime":"codex"}`}} {
		if code, v := post(c[0], c[1]); code != 400 {
			t.Errorf("%v: %d %v", c, code, v)
		}
	}
	if code, v := post("plain", ""); code != 200 || v["choice"] != nil {
		t.Errorf("a seat without runtimes: %d %v", code, v)
	}
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("GET", "/seats", nil))
	if b := w.Body.String(); !strings.Contains(b, `"runtimes":[{"id":"claude","label":"Claude","adapter":"claude","model":"opus","models":["opus","sonnet","refused-model"]`) ||
		strings.Contains(b, "CLAUDE_ONLY") || strings.Contains(b, "SECRET") {
		t.Errorf("seats: %s", b)
	}
}

// Agent System seats carry their own `runtimes` object. It is not the host's, and must not stop the seat.
func TestAgentSystemRuntimesObjectIsIgnored(t *testing.T) {
	boot := t.TempDir()
	writeSeat(t, boot, "lead", "concurrent")
	file := filepath.Join(boot, "lead", "launch.json")
	var launch map[string]any
	b, _ := os.ReadFile(file)
	if err := json.Unmarshal(b, &launch); err != nil {
		t.Fatal(err)
	}
	launch["runtimes"] = map[string]any{"claude": map[string]any{"acp": map[string]any{"adapter": "claude", "protocol": 1}, "model": "opus"}}
	b, _ = json.Marshal(launch)
	if err := os.WriteFile(file, b, 0o644); err != nil {
		t.Fatal(err)
	}
	s := seats.Load(filepath.Join(boot, "lead"))
	if s.Err != "" || s.ACP.Adapter != "claude" || s.Model != "opus" || len(s.Runtimes) != 0 {
		t.Fatalf("%q %+v", s.Err, s.Launch)
	}
}
