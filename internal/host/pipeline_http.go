package host

import (
	"net/http"
	"sort"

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
			writeJSON(w, 503, map[string]string{"error": "configure the host bearer token to use the pipeline API"})
			return
		}
		pm.ServeHTTP(w, r)
	})
	for _, prefix := range []string{"/policy", "/policy/", "/decisions", "/decisions/", "/denials"} {
		mux.Handle(prefix, handler)
	}
}
func (h *Host) effectivePolicy(w http.ResponseWriter, r *http.Request) {
	b := h.pipeline.Policy()
	type tool struct {
		Name      string `json:"name"`
		Transport string `json:"transport"`
		Allowed   bool   `json:"allowed"`
		Status    string `json:"status"`
		Floor     bool   `json:"floor"`
	}
	tools := []tool{}
	names := append([]string{}, DefaultSurfaceTools...)
	if seatID := r.URL.Query().Get("seat"); seatID != "" {
		s, ok := h.seat(seatID)
		if !ok {
			writeJSON(w, 404, map[string]string{"error": "seat not found"})
			return
		}
		names = allowedTools(s)
	}
	names = append(names, r.URL.Query()["mcp"]...)
	sort.Strings(names)
	seen := map[string]bool{}
	for _, name := range names {
		if seen[name] {
			continue
		}
		seen[name] = true
		status := "advisory"
		if h.cfg.SurfaceMCP != "" && b.ActiveContext.ToolsOnly != nil {
			status = "enforced"
		}
		tools = append(tools, tool{name, "mcp", b.Allows(name), status, pipeline.Floor(name)})
	}
	for _, name := range r.URL.Query()["native"] {
		status := "advisory"
		if b.ActiveContext.ToolsOnly != nil {
			status = "denied-on-ask"
		}
		tools = append(tools, tool{name, "native", b.Allows(name), status, pipeline.Floor(name)})
	}
	for _, name := range r.URL.Query()["external"] {
		tools = append(tools, tool{name, "external", b.Allows(name), "advisory", false})
	}
	writeJSON(w, 200, map[string]any{"version": 1, "revision": b.Revision, "mode": b.Mode, "delivery_effect": "none", "active_context": b.ActiveContext, "tools": tools,
		"native_limit": "Native tools are checked only on ACP permission requests with stable identities; unknown requests are denied when enabled. Tools that do not ask and MCP servers outside this proxy remain advisory.",
		"tool_scope":   "allowed reports context policy only; seat grants and upstream approvals still apply. Patterns in seat grants are not an inventory of available upstream tools.", "typing_heartbeat": map[string]any{"supported": false, "proposed_contract": "PUT /policy/activity {seat, session, typing, ttl_ms}; future busy-state preview only; no prompt injection"}})
}
