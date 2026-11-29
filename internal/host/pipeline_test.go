package host

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
	wire "github.com/hollis-labs/libs/agent/pipeline"
	chatstream "github.com/hollis-labs/libs/ui/ui-go/chatstream"
	"github.com/hollis-skunkworks/seat-host/internal/pipeline"
	"github.com/hollis-skunkworks/seat-host/internal/seats"
)

func TestPipelinePreservesFakeAgentWireExactly(t *testing.T) {
	h := testHost(t)
	s := newSession(h, Record{ID: "wire", Seat: "designer"})
	h.sessions[s.rec.ID] = s
	run, err := s.Start(context.Background(), chat.Turn{RunID: "source", Text: "hello"})
	if err != nil {
		t.Fatal(err)
	}
	fixture := collect(t, run)
	run.(*turn).pipeline.Stats()
	// Replay exactly the same provider events through both normalization/tap paths.
	// This compares every JSON byte, including timestamps, part metadata and order.
	on := newTurn(nil, nil, "", "wire-test", "", "")
	on.pipeline = h.pipeline.Start("designer", "wire", "wire-test", true)
	on.push(fixture)
	withTap := collect(t, on)
	stats := on.pipeline.Stats()
	if stats.Decisions == 0 || stats.DroppedDecisions != 0 {
		t.Fatalf("shadow coverage: %+v", stats)
	}
	b := h.pipeline.Policy()
	b.Mode = "off"
	if _, err = h.pipeline.Update(context.Background(), sealHostPolicy(b)); err != nil {
		t.Fatal(err)
	}
	off := newTurn(nil, nil, "", "wire-test", "", "")
	off.pipeline = h.pipeline.Start("designer", "wire", "wire-test", true)
	off.push(fixture)
	withoutTap := collect(t, off)
	a, _ := json.Marshal(withTap)
	z, _ := json.Marshal(withoutTap)
	if !bytes.Equal(a, z) {
		t.Fatalf("wire changed\non=%s\noff=%s", a, z)
	}
	for _, ev := range withTap {
		if ev.Kind == "pipeline.decision" {
			t.Fatal("sidecar was injected into live stream")
		}
	}
}
func TestHardAllowlistFiltersListAndRejectsStaleCalls(t *testing.T) {
	var calls []string
	up := fakeSurfaceMCP(t, &calls)
	defer up.Close()
	h := testHost(t)
	h.cfg.SurfaceMCP = up.URL
	s := newSession(h, Record{ID: "tools", Seat: "skills"})
	s.mcpToken = "session-token"
	s.mcpTools = allowedTools(seats.Seat{Launch: seats.Launch{SurfaceTools: []string{"notes_read", "desk_close"}}})
	h.sessions[s.rec.ID] = s
	handler := h.Handler(http.NotFoundHandler(), "host-token")
	post := func(body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest("POST", "/mcp/s/tools", strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer session-token")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		return w
	}
	list := `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`
	if w := post(list); !strings.Contains(w.Body.String(), "desk_close") {
		t.Fatal("no-list behavior changed", w.Body.String())
	}
	b := h.pipeline.Policy()
	b.Scopes[0].Snapshot.ToolsRestricted = true
	b.Scopes[0].Snapshot.ToolsOnly = []string{"notes_read"}
	if _, err := h.pipeline.Update(context.Background(), sealHostPolicy(b)); err != nil {
		t.Fatal(err)
	}
	w := post(list)
	for _, want := range []string{"notes_read", "card_ask", "card_show", "cite_resolve"} {
		if !strings.Contains(w.Body.String(), want) {
			t.Errorf("missing %s: %s", want, w.Body.String())
		}
	}
	if strings.Contains(w.Body.String(), "desk_close") {
		t.Fatal("denied tool still advertised")
	}
	w = post(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"desk_close"}}`)
	if !strings.Contains(w.Body.String(), "active_context.tools_only") {
		t.Fatal(w.Body.String())
	}
	for _, name := range []string{"notes_read", "card_ask"} {
		w = post(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"` + name + `"}}`)
		if strings.Contains(w.Body.String(), `"error"`) {
			t.Fatal(w.Body.String())
		}
	}
	for _, c := range calls {
		if strings.HasPrefix(c, "desk_close") {
			t.Fatal("stale call reached upstream")
		}
	}
	ds, err := h.pipeline.Store.Denials(context.Background(), "skills")
	if err != nil || len(ds) != 2 || ds[0].Tool != "desk_close" || ds[0].SnapshotID != h.pipeline.Policy().Scopes[0].Snapshot.ID {
		t.Fatalf("audit %v %v", ds, err)
	}
}
func TestHardAllowlistPrecedesNativeStandingGrant(t *testing.T) {
	h := testHost(t)
	h.grants.items = []ToolGrant{{Seat: "designer", Tool: "Write", CreatedAt: time.Now()}}
	b := h.pipeline.Policy()
	b.Scopes[0].Snapshot.ToolsRestricted = true
	b.Scopes[0].Snapshot.ToolsOnly = []string{"Read"}
	if _, err := h.pipeline.Update(context.Background(), sealHostPolicy(b)); err != nil {
		t.Fatal(err)
	}
	s := newSession(h, Record{ID: "native", Seat: "designer"})
	h.sessions[s.rec.ID] = s
	r, err := s.Start(context.Background(), chat.Turn{RunID: "native-run", Text: "approve"})
	if err != nil {
		t.Fatal(err)
	}
	evs := collect(t, r)
	for _, ev := range evs {
		if ev.Verb == chatstream.VerbApprovalRequest {
			t.Fatal("disallowed native tool reached owner approval")
		}
	}
	tr := r.(*turn)
	tr.mu.Lock()
	a := append([]*approvalRec(nil), tr.approvals...)
	tr.mu.Unlock()
	if len(a) != 1 || !strings.Contains(a[0].Decision, "denied by active_context") {
		t.Fatalf("standing grant bypassed hard list: %+v", a)
	}
	if stats := tr.pipeline.Stats(); stats.AllowlistDenials != 1 {
		t.Fatal(stats)
	}
	ds, err := h.pipeline.Store.Denials(context.Background(), "designer")
	if err != nil || len(ds) != 1 || ds[0].Tool != "Write" {
		t.Fatalf("native audit %v %v", ds, err)
	}
}
func TestPipelineHTTPAuthPolicyAndFeedback(t *testing.T) {
	h := testHost(t)
	handler := h.Handler(http.NotFoundHandler(), "token")
	request := func(method, path, body, token string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		if token != "" {
			r.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		return w
	}
	for _, path := range []string{"/decisions", "/decisions/export", "/decisions/events", "/decisions/replay", "/denials", "/policy", "/policy/effective"} {
		if w := request("GET", path, "", ""); w.Code != 401 {
			t.Fatalf("unauthenticated %s: %d", path, w.Code)
		}
	}
	b := h.pipeline.Policy()
	b.Scopes[0].Snapshot.ToolsRestricted = true
	b.Scopes[0].Snapshot.ToolsOnly = []string{"Read"}
	b = sealHostPolicy(b)
	raw, _ := json.Marshal(b)
	if w := request("PUT", "/policy", string(raw), "token"); w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	if w := request("PUT", "/policy", string(raw), "token"); w.Code != 200 {
		t.Fatal("idempotent write rejected", w.Body.String())
	}
	if w := request("GET", "/policy/effective?native=Read&native=Write&external=remote_delete", "", "token"); strings.Contains(w.Body.String(), "denied-on-ask") || !strings.Contains(w.Body.String(), "advisory") {
		t.Fatal(w.Body.String())
	}
	tr := h.pipeline.Start("designer", "s", "http-run", true)
	tr.Push(chatstream.Event{Verb: chatstream.VerbMessageStart, MessageID: "message", Role: "assistant"})
	tr.Push(chatstream.Event{Verb: chatstream.VerbPartStart, PartID: "p", Kind: "text"})
	tr.Push(chatstream.Event{Verb: chatstream.VerbPartDelta, PartID: "p", Text: "completed"})
	tr.Push(chatstream.Event{Verb: chatstream.VerbMessageEnd})
	tr.Stats()
	rows, err := h.pipeline.Store.List(context.Background(), pipeline.Query{Run: "http-run"})
	if err != nil || len(rows) != 1 {
		t.Fatalf("%v %v", rows, err)
	}
	d := rows[0]
	path := "/decisions/" + d.ID + "/feedback"
	if w := request("POST", path, `{"verdict":"wrong","scope":"everywhere"}`, "token"); w.Code != 422 {
		t.Fatal("feedback was allowed to configure policy")
	}
	w := request("POST", path, `{"client_request_id":"feedback-1","scope":"log-only","reasons":[],"verdict":"wrong","corrected":{"kind":"notice"},"comment":"routine"}`, "token")
	if w.Code != 201 || !strings.Contains(w.Body.String(), "log-only") {
		t.Fatal(w.Body.String())
	}
	w = request("GET", "/decisions?message=message&seat=designer", "", "token")
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"feedback_count":1`) {
		t.Fatal(w.Body.String())
	}
	w = request("GET", "/decisions/export?run=http-run", "", "token")
	if w.Header().Get("Content-Type") != "application/x-ndjson" || !strings.Contains(w.Body.String(), d.ID) {
		t.Fatal(w.Body.String())
	}
	w = request("GET", "/decisions/"+d.ID, "", "token")
	if w.Code != 200 || !strings.Contains(w.Body.String(), "routine") {
		t.Fatal(w.Body.String())
	}

	if h.pipeline.Policy().Revision != 1 {
		t.Fatal("feedback mutated policy")
	}
}

func TestNativeAllowlistAllowsKnownAndDeniesUnknown(t *testing.T) {
	for _, tt := range []struct{ prompt, reason string }{{"approve", "standing grant"}, {"approve-unknown", "denied by active_context.tools_only: unknown"}} {
		t.Run(tt.prompt, func(t *testing.T) {
			h := testHost(t)
			h.grants.items = []ToolGrant{{Seat: "designer", Tool: "Write", CreatedAt: time.Now()}}
			b := h.pipeline.Policy()
			b.Scopes[0].Snapshot.ToolsRestricted = true
			b.Scopes[0].Snapshot.ToolsOnly = []string{"Write"}
			if _, err := h.pipeline.Update(context.Background(), sealHostPolicy(b)); err != nil {
				t.Fatal(err)
			}
			s := newSession(h, Record{ID: "native", Seat: "designer"})
			h.sessions[s.rec.ID] = s
			run, err := s.Start(context.Background(), chat.Turn{RunID: "native", Text: tt.prompt})
			if err != nil {
				t.Fatal(err)
			}
			collect(t, run)
			tr := run.(*turn)
			tr.mu.Lock()
			defer tr.mu.Unlock()
			if len(tr.approvals) != 1 || tr.approvals[0].Decision != tt.reason {
				t.Fatalf("permission result: %+v", tr.approvals)
			}
		})
	}
}
func TestHardAllowlistRejectsUnfilterableToolList(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("data: unparseable upstream list\n\n"))
	}))
	defer up.Close()
	h := testHost(t)
	h.cfg.SurfaceMCP = up.URL
	s := newSession(h, Record{ID: "tools", Seat: "skills"})
	s.mcpToken = "tok"
	s.mcpTools = allowedTools(seats.Seat{})
	h.sessions[s.rec.ID] = s
	b := h.pipeline.Policy()
	b.Scopes[0].Snapshot.ToolsRestricted = true
	b.Scopes[0].Snapshot.ToolsOnly = []string{}
	if _, err := h.pipeline.Update(context.Background(), sealHostPolicy(b)); err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest("POST", "/mcp/s/tools", strings.NewReader(`{"id":1,"method":"tools/list"}`))
	r.Header.Set("Authorization", "Bearer tok")
	w := httptest.NewRecorder()
	h.Handler(http.NotFoundHandler(), "token").ServeHTTP(w, r)
	if w.Code != 502 || strings.Contains(w.Body.String(), "unparseable") {
		t.Fatal("unfiltered list escaped", w.Body.String())
	}
}

func TestAllowlistDenialsRemainInTelemetryWhenRecordingOff(t *testing.T) {
	h := testHost(t)
	b := h.pipeline.Policy()
	b.Mode = "off"
	b.Scopes[0].Snapshot.ToolsRestricted = true
	b.Scopes[0].Snapshot.ToolsOnly = []string{}
	if _, err := h.pipeline.Update(context.Background(), sealHostPolicy(b)); err != nil {
		t.Fatal(err)
	}
	s := newSession(h, Record{ID: "off", Seat: "designer"})
	h.sessions[s.rec.ID] = s
	run, err := s.Start(context.Background(), chat.Turn{RunID: "off-run", Text: "approve"})
	if err != nil {
		t.Fatal(err)
	}
	collect(t, run)
	eventually(t, func() bool {
		raw, e := os.ReadFile(filepath.Join(h.cfg.Root, "telemetry", time.Now().UTC().Format("2006-01-02")+".jsonl"))
		if e != nil {
			return false
		}
		var record RunRecord
		return json.Unmarshal(bytes.TrimSpace(raw), &record) == nil && record.Pipeline.AllowlistDenials == 1 && record.Pipeline.Decisions == 0
	})
}

func sealHostPolicy(b pipeline.Bundle) pipeline.Bundle {
	b.Revision++
	b.Writer = "host-test"
	for i := range b.Scopes {
		b.Scopes[i].Snapshot.ID, _ = wire.SnapshotID(b.Scopes[i].Snapshot)
	}
	b.Digest, _ = wire.Digest(wire.PolicyBundle(b))
	return b
}

func TestPipelineSeesCancellationBeforeSyntheticMessageEnd(t *testing.T) {
	h := testHost(t)
	s := newSession(h, Record{ID: "cancel", Seat: "designer", ConversationID: "conversation"})
	h.sessions["cancel"] = s
	run, e := s.Start(context.Background(), chat.Turn{RunID: "cancel-run", ConversationID: "conversation", Text: "long"})
	if e != nil {
		t.Fatal(e)
	}
	cancelled := false
	for ev, e := range run.Events() {
		if e != nil {
			t.Fatal(e)
		}
		if ev.Verb == chatstream.VerbPartDelta && !cancelled {
			cancelled = true
			run.Cancel()
		}
	}
	run.(*turn).pipeline.Stats()
	rows, e := h.pipeline.Store.List(context.Background(), pipeline.Query{Run: "cancel-run"})
	if e != nil || len(rows) != 1 || rows[0].Completeness != "aborted" || rows[0].Confidence > .5 {
		t.Fatal(rows, e)
	}
}
