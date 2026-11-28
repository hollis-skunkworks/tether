package host

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
	"github.com/hollis-labs/libs/agent/chat/chattest"
	"github.com/hollis-labs/libs/agent/chat/memstore"
	chatstream "github.com/hollis-labs/libs/ui/ui-go/chatstream"
	streamhub "github.com/hollis-labs/libs/ui/ui-go/streamhub"
)

func writeSeat(t *testing.T, root, id, shape string) {
	t.Helper()
	dir := filepath.Join(root, id)
	if err := os.MkdirAll(filepath.Join(dir, "state"), 0o755); err != nil {
		t.Fatal(err)
	}
	launch := map[string]any{
		"schema": "seat-launch/0", "seat": id, "name": id, "shape": shape, "max_sessions": 2, "runtime": "claude",
		"acp": map[string]any{"adapter": "claude", "protocol": 1}, "env": map[string]string{"SEATHOST_FAKE_ACP": "1"},
		"mcp_config": ".mcp.json", "strict_mcp": true, "model": "opus", "effort": "high", "permission_mode": "auto",
		"continuity": map[string]any{"progress": "state/progress.md", "worklist": "state/worklist.json"}, "lock": "seat.lock",
	}
	b, _ := json.Marshal(launch)
	files := map[string]string{
		"launch.json": string(b), ".mcp.json": `{"mcpServers":{}}`, "seat.lock": `{"seat":"` + id + `","repo_sha":"abc"}`,
		"state/progress.md": "# progress\nstep 3 of 5", "state/worklist.json": `{"items":[]}`,
	}
	for f, c := range files {
		if err := os.WriteFile(filepath.Join(dir, f), []byte(c), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func testHost(t *testing.T) *Host {
	t.Helper()
	boot := t.TempDir()
	writeSeat(t, boot, "designer", "continuity")
	writeSeat(t, boot, "skills", "concurrent")
	h, err := New(Config{BootRoot: boot, Root: t.TempDir(), Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Adapters: map[string][]string{"claude": {os.Args[0], "-test.run=^$"}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Shutdown)
	return h
}

func TestRunnerConformance(t *testing.T) {
	chattest.RunnerConformance(t, chattest.RunnerHarness{
		New: func(t *testing.T) chat.Runner {
			h := testHost(t)
			s := newSession(h, Record{ID: newID("skills"), Seat: "skills", CreatedAt: time.Now()})
			h.sessions[s.rec.ID] = s
			return s
		},
		Text: "hello", LongText: "long", ApprovalText: "approve",
	})
}

func collect(t *testing.T, run chat.Run) []chatstream.Event {
	t.Helper()
	var evs []chatstream.Event
	for ev, err := range run.Events() {
		if err != nil {
			t.Fatal(err)
		}
		evs = append(evs, ev)
	}
	return evs
}

func TestUsageTelemetryAndResume(t *testing.T) {
	h := testHost(t)
	s := newSession(h, Record{ID: newID("designer"), Seat: "designer", CreatedAt: time.Now()})
	h.sessions[s.rec.ID] = s
	run, err := s.Start(context.Background(), chat.Turn{RunID: "r1", Text: "hello"})
	if err != nil {
		t.Fatal(err)
	}
	evs := collect(t, run)
	var usage *chatstream.Usage
	for _, ev := range evs {
		if ev.Verb == chatstream.VerbUsage {
			usage = ev.Usage
		}
	}
	if usage == nil || usage.CacheRead != 100 || usage.UncachedInput != 3 || usage.Output != 5 {
		t.Fatalf("usage = %+v", usage)
	}
	if got := s.record().Title; got != "hello" {
		t.Errorf("title = %q", got)
	}
	// telemetry is written after the run ends
	deadline := time.Now().Add(2 * time.Second)
	var rec RunRecord
	for time.Now().Before(deadline) {
		matches, _ := filepath.Glob(filepath.Join(h.cfg.Root, "telemetry", "*.jsonl"))
		if len(matches) == 1 {
			b, _ := os.ReadFile(matches[0])
			if json.Unmarshal(b, &rec) == nil {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if rec.Schema != "seathost.run/1" || rec.Outcome != "run.finish" || rec.Seat != "designer" || len(rec.SeatLock) == 0 || rec.Context == nil {
		t.Fatalf("run record = %+v", rec)
	}

	// Restart resumes the ACP session: no continuity files are attached.
	s.stop()
	if s.status().State != StateStopped {
		t.Fatalf("state after stop = %s", s.status().State)
	}
	run, err = s.Start(context.Background(), chat.Turn{RunID: "r2", Text: "echo-count"})
	if err != nil {
		t.Fatal(err)
	}
	if txt := text(collect(t, run)); txt != "blocks=1" {
		t.Errorf("resumed prompt: %q, want blocks=1", txt)
	}

	// A lost session: resume fails, a fresh one starts with the continuity files.
	s.stop()
	s.update(func(r *Record) { r.NativeRef = "gone-session" })
	run, err = s.Start(context.Background(), chat.Turn{RunID: "r3", Text: "echo-count"})
	if err != nil {
		t.Fatal(err)
	}
	if txt := text(collect(t, run)); txt != "blocks=4" { // progress, worklist, notice, text
		t.Errorf("fresh continuity prompt: %q, want blocks=4", txt)
	}
}

func text(evs []chatstream.Event) string {
	var b strings.Builder
	for _, ev := range evs {
		if ev.Verb == chatstream.VerbPartDelta {
			b.WriteString(ev.Text)
		}
	}
	return b.String()
}

func TestCrashIsReported(t *testing.T) {
	h := testHost(t)
	s := newSession(h, Record{ID: newID("skills"), Seat: "skills", CreatedAt: time.Now()})
	h.sessions[s.rec.ID] = s
	if err := s.ensureRunning(); err != nil {
		t.Fatal(err)
	}
	if st := s.status().State; st != StateIdle {
		t.Fatalf("state = %s", st)
	}
	p, _ := os.FindProcess(s.status().PID)
	_ = p.Kill()
	deadline := time.Now().Add(3 * time.Second)
	for s.status().State != StateCrashed && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if st := s.status(); st.State != StateCrashed || st.LastError == "" {
		t.Fatalf("after kill: %+v", st)
	}
}

// TestWire drives the HTTP surface end to end: open a session, attach, submit
// a turn, read it on the SSE stream.
func TestWire(t *testing.T) {
	h := testHost(t)
	svc, err := chat.NewService(chat.Config{Agents: h.Agents, Log: streamhub.NewMemoryLog(), Control: memstore.NewControl()})
	if err != nil {
		t.Fatal(err)
	}
	h.SetService(svc)
	ch, _ := chat.NewHandler(svc, func(context.Context, string, chat.Permission) error { return nil })
	srv := httptest.NewServer(h.Handler(ch, "tok"))
	defer srv.Close()

	do := func(method, path, body string) (int, map[string]any) {
		req, _ := http.NewRequest(method, srv.URL+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer tok")
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		var v map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&v)
		return resp.StatusCode, v
	}
	if r, _ := http.Get(srv.URL + "/seats"); r.StatusCode != 401 {
		t.Fatalf("no token: %d", r.StatusCode)
	}
	code, st := do("POST", "/seats/designer/sessions", "")
	if code != 200 {
		t.Fatalf("open: %d %v", code, st)
	}
	id, conv := st["id"].(string), st["conversation_id"].(string)
	if _, again := do("POST", "/seats/designer/sessions", ""); again["id"] != id {
		t.Fatalf("continuity seat opened a second session: %v", again["id"])
	}
	code, att := do("POST", "/chat/v1/conversations/"+conv+"/attachments", `{"role":"controller","stream":"deltas"}`)
	if code != 201 {
		t.Fatalf("attach: %d %v", code, att)
	}
	aid := att["attachment_id"].(string)
	code, rc := do("POST", "/chat/v1/conversations/"+conv+"/turns", `{"attachment":"`+aid+`","text":"hello"}`)
	if code != 202 {
		t.Fatalf("turn: %d %v", code, rc)
	}
	req, _ := http.NewRequest("GET", srv.URL+"/chat/v1/conversations/"+conv+"/events?attachment="+aid+"&after=0", nil)
	req.Header.Set("Authorization", "Bearer tok")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := http.DefaultClient.Do(req.WithContext(ctx))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var got strings.Builder
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var ev chatstream.Event
		_ = json.Unmarshal([]byte(line[6:]), &ev)
		if ev.Verb == chatstream.VerbPartDelta && ev.Kind == "" {
			got.WriteString(ev.Text)
		}
		// A run that finished before this stream subscribed is history: its deltas are left
		// out and part.end carries the text.
		if ev.Verb == chatstream.VerbPartEnd && len(ev.Final) > 0 {
			var f struct {
				Text string `json:"text"`
			}
			if json.Unmarshal(ev.Final, &f) == nil {
				got.WriteString(f.Text)
			}
		}
		if ev.Verb == chatstream.VerbRunFinish {
			break
		}
	}
	if !strings.Contains(got.String(), "Hi there") {
		t.Fatalf("stream text = %q", got.String())
	}
	code, seatsV := do("GET", "/seats", "")
	if code != 200 || len(seatsV["seats"].([]any)) != 2 {
		t.Fatalf("seats: %d %v", code, seatsV)
	}
}
