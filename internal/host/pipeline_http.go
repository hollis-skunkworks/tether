package host

import (
	"net/http"
	"slices"
	"sort"
	"time"

	wire "github.com/hollis-labs/libs/agent/pipeline"
	"github.com/hollis-skunkworks/seat-host/internal/pipeline"
)

func (h *Host) pipelineRoutes(mux *http.ServeMux, token string) {
	pm := http.NewServeMux()
	if h.pipeline != nil {
		h.pipeline.Register(pm)
	}
	pm.HandleFunc("GET /policy/effective", h.effectivePolicy)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if token == "" {
			writeJSON(w, 503, wire.Error{Schema: wire.ErrorSchema, Code: "unavailable", Message: "configure the host bearer token to use the pipeline API"})
			return
		}
		pm.ServeHTTP(w, r)
	})
	for _, prefix := range []string{"/policy", "/policy/", "/decisions", "/decisions/", "/denials", "/events", "/replays"} {
		mux.Handle(prefix, handler)
	}
}
func (h *Host) effectivePolicy(w http.ResponseWriter, r *http.Request) {
	b := h.pipeline.Policy()
	seatID, sessionID := r.URL.Query().Get("seat"), r.URL.Query().Get("session")
	ask := false
	proxy := h.cfg.SurfaceMCP != ""
	if sessionID != "" {
		h.mu.Lock()
		s := h.sessions[sessionID]
		h.mu.Unlock()
		if s == nil {
			writeJSON(w, 404, wire.Error{Schema: wire.ErrorSchema, Code: "not_found", Message: "session not found"})
			return
		}
		rec := s.record()
		if seatID != "" && seatID != rec.Seat {
			writeJSON(w, 400, wire.Error{Schema: wire.ErrorSchema, Code: "invalid_request", Message: "session belongs to another seat"})
			return
		}
		seatID = rec.Seat
		seat, _ := h.seat(seatID)
		ask = rec.Ask && profileFor(seat.ACP.Adapter).AskMode != ""
		proxy = s.surfaceMCP() != ""
	}
	names := append([]string{}, DefaultSurfaceTools...)
	if seatID != "" {
		s, ok := h.seat(seatID)
		if !ok {
			writeJSON(w, 404, wire.Error{Schema: wire.ErrorSchema, Code: "not_found", Message: "seat not found"})
			return
		}
		names = allowedTools(s)
	}
	scope := b.Resolve(seatID, sessionID, time.Now())
	snap := scope.Snapshot
	out := wire.PolicyEffective{Schema: wire.EffectiveSchema, AppliedRevision: b.Revision, Scope: scope.Scope, Snapshot: wire.EffectiveSnapshot{ID: snap.ID, Name: snap.Name, ToolsRestricted: snap.ToolsRestricted}, Session: wire.EffectiveSession{AskGated: ask}, Tools: []wire.EffectiveTool{}, Limits: []string{"Native and external MCP tools are checked only when the adapter asks permission with a stable tool identity; a tool that runs without asking is not blocked.", "Allowed reports context policy; seat grants and upstream approvals still apply."}}
	names = append(names, r.URL.Query()["mcp"]...)
	if !proxy {
		names = nil
		out.Limits = append(out.Limits, "No Surface MCP proxy is configured for this scope; no proxy tools are reported as enforced.")
	}
	sort.Strings(names)
	seen := map[string]bool{}
	add := func(name, transport, status string) {
		out.Tools = append(out.Tools, wire.EffectiveTool{Name: name, Transport: transport, Allowed: snap.AllowsTool(name, b.Floor), Floor: pipeline.Floor(name) || slices.Contains(b.Floor, name), Status: status})
	}
	for _, name := range names {
		if seen[name] {
			continue
		}
		seen[name] = true
		status := "advisory"
		if proxy {
			status = "enforced"
		}
		add(name, "mcp-proxy", status)
	}
	status := "advisory"
	if ask {
		status = "denied-on-ask"
	}
	for _, name := range r.URL.Query()["native"] {
		add(name, "native", status)
	}
	for _, name := range r.URL.Query()["external"] {
		add(name, "external-mcp", status)
	}
	writeJSON(w, 200, out)
}
