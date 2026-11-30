package host

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
)

// Handler serves the seat routes and mounts the chat wire at /chat/v1/.
//
//	GET    /health
//	GET    /seats                          seats with their live sessions
//	POST   /seats/{seat}/sessions          open (continuity: get-or-create; concurrent: new)
//	GET    /sessions/{id}                  status
//	POST   /sessions/{id}/start|stop|restart
//	POST   /sessions/{id}/reset            body {attachment}: fresh session from the continuity files
//	DELETE /sessions/{id}                  stop and archive
//	GET    /sessions/{id}/logs?lines=200   agent stderr tail
//	GET    /agencies                       the Agency > Division > Cell structure (org.go)
//	POST|PATCH|DELETE /agencies, /divisions, /cells   change it (org.go)
//	*      /chat/v1/...                    libs/agent/chat wire; the agent name is the session id
//
// When token is non-empty every route but /health needs "Authorization: Bearer <token>".
func (h *Host) Handler(chatHandler http.Handler, token string) http.Handler {
	mux := http.NewServeMux()
	h.pipelineRoutes(mux, token)
	mux.Handle("/chat/v1/", http.StripPrefix("/chat/v1", chatHandler))
	// The agents' view of the Surface app's MCP endpoint; authenticated per session, not by token.
	mux.HandleFunc("POST /mcp/s/{id}", h.mcpProxy)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		host, _ := os.Hostname()
		writeJSON(w, 200, map[string]any{"ok": true, "host": host, "version": Version})
	})
	mux.HandleFunc("GET /seats", func(w http.ResponseWriter, r *http.Request) {
		v, err := h.seatsWithKind()
		if err != nil {
			writeErr(w, err)
			return
		}
		host, _ := os.Hostname()
		writeJSON(w, 200, map[string]any{"host": host, "seats": v})
	})
	mux.HandleFunc("GET /grants", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{"grants": h.ToolGrants()})
	})
	mux.HandleFunc("DELETE /seats/{seat}/grants/{tool}", func(w http.ResponseWriter, r *http.Request) {
		if err := h.RevokeToolGrant(r.PathValue("seat"), r.PathValue("tool")); err != nil {
			writeErr(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /approvals", func(w http.ResponseWriter, r *http.Request) {
		v, err := h.Approvals(r.Context())
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, 200, map[string]any{"approvals": v})
	})
	mux.HandleFunc("POST /approvals/answer", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Approvals []ApprovalRef `json:"approvals"`
			Decision  string        `json:"decision"`
			Scope     string        `json:"scope"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&body); err != nil || len(body.Approvals) == 0 ||
			(body.Decision != "allow" && body.Decision != "deny") || (body.Scope != "" && body.Scope != "once" && body.Scope != "conversation" && body.Scope != "always") {
			writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request",
				"message": `body: {approvals: [{conversation_id, approval_id}], decision: "allow"|"deny", scope?: "once"|"conversation"|"always"}`})
			return
		}
		d := chat.Decision{Allow: body.Decision == "allow", Scope: chat.ScopeOnce}
		if body.Scope != "" {
			d.Scope = chat.Scope(body.Scope)
		}
		writeJSON(w, 200, map[string]any{"results": h.AnswerApprovals(r.Context(), body.Approvals, d)})
	})
	mux.HandleFunc("POST /seats/{seat}/send", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Text            string `json:"text"`
			Session         string `json:"session"`
			Queue           bool   `json:"queue"`
			Start           *bool  `json:"start"`             // false: 409 no_open_session instead of opening a session
			ClientRequestID string `json:"client_request_id"` // a retried send lands once
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&body); err != nil || strings.TrimSpace(body.Text) == "" {
			writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": "body: {text, session?}"})
			return
		}
		result, err := h.SendToSeatOpts(r.Context(), r.PathValue("seat"), SendOpts{Text: body.Text, Session: body.Session, Queue: body.Queue,
			Start: body.Start == nil || *body.Start, RequestID: body.ClientRequestID})
		if errors.Is(err, ErrNoOpenSession) {
			writeJSON(w, http.StatusConflict, map[string]any{"code": "no_open_session", "message": "the seat has no open session and start is false"})
			return
		}
		if errors.Is(err, chat.ErrBusy) {
			writeJSON(w, http.StatusConflict, map[string]any{"code": "run_active", "message": "the agent is busy with a turn; try again when it finishes", "session": result.Session})
			return
		}
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, 202, result)
	})
	h.messageRoutes(mux)
	h.orgRoutes(mux)
	mux.HandleFunc("PATCH /seats/{seat}", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			DisplayName *string `json:"display_name"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&body); err != nil || body.DisplayName == nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": "body: {display_name}"})
			return
		}
		if err := h.SetSeatName(r.PathValue("seat"), *body.DisplayName); err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, 200, map[string]any{"seat": r.PathValue("seat"), "display_name": h.seatName(r.PathValue("seat"))})
	})
	mux.HandleFunc("POST /seats/{seat}/sessions", func(w http.ResponseWriter, r *http.Request) {
		// Optional body {surface_mcp}: a dev copy of the Surface app asks for its own sessions.
		var body struct {
			SurfaceMCP string `json:"surface_mcp"`
		}
		_ = json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&body)
		target, terr := checkSurfaceTarget(body.SurfaceMCP)
		if terr != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": terr.Error()})
			return
		}
		st, err := h.OpenSessionFor(r.Context(), r.PathValue("seat"), target)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, 200, st)
	})
	mux.HandleFunc("DELETE /sessions/{id}/queue/{queue}", func(w http.ResponseWriter, r *http.Request) {
		if err := h.DeleteQueued(r.PathValue("id"), r.PathValue("queue")); err != nil {
			writeErr(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /sessions/{id}", func(w http.ResponseWriter, r *http.Request) {
		st, err := h.Status(r.PathValue("id"))
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, 200, st)
	})
	mux.HandleFunc("PUT /sessions/{id}/maintenance", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Hold *bool `json:"hold"`
		}
		dec := json.NewDecoder(io.LimitReader(r.Body, 1<<16))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&body); err != nil || body.Hold == nil {
			writeJSON(w, 400, map[string]any{"code": "invalid_request", "message": "body: {hold: true|false}"})
			return
		}
		st, err := h.SetMaintenance(r.Context(), r.PathValue("id"), *body.Hold)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, 200, st)
	})
	mux.HandleFunc("PATCH /sessions/{id}/native", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			NativeRef      *string `json:"native_ref"`
			StrictResume   *bool   `json:"strict_resume"`
			PendingHandoff *string `json:"pending_handoff"`
		}
		dec := json.NewDecoder(io.LimitReader(r.Body, 128<<10))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&body); err != nil || body.NativeRef == nil || body.StrictResume == nil || body.PendingHandoff == nil {
			writeJSON(w, 400, map[string]any{"code": "invalid_request", "message": "body: {native_ref, strict_resume, pending_handoff}; all fields required"})
			return
		}
		st, err := h.SetNative(r.PathValue("id"), NativeState{*body.NativeRef, *body.StrictResume, *body.PendingHandoff})
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, 200, st)
	})
	for name, fn := range map[string]func(string) (Status, error){"start": h.Start, "stop": h.Stop, "restart": h.Restart} {
		mux.HandleFunc("POST /sessions/{id}/"+name, func(w http.ResponseWriter, r *http.Request) {
			st, err := fn(r.PathValue("id"))
			if err != nil {
				writeJSON(w, http.StatusBadGateway, map[string]any{"code": "agent_error", "message": err.Error(), "status": st})
				return
			}
			writeJSON(w, 200, st)
		})
	}
	mux.HandleFunc("POST /sessions/{id}/reset", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Attachment string `json:"attachment"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		st, err := h.Reset(r.Context(), r.PathValue("id"), body.Attachment)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, 200, st)
	})
	mux.HandleFunc("PATCH /sessions/{id}", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Title *string `json:"title"`
			Ask   *bool   `json:"ask"`
		}
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&body); err != nil || (body.Title == nil && body.Ask == nil) {
			writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": "body: {title?, ask?}"})
			return
		}
		var st Status
		var err error
		if body.Title != nil {
			if st, err = h.Rename(r.PathValue("id"), *body.Title); err != nil {
				writeErr(w, err)
				return
			}
		}
		if body.Ask != nil {
			if st, err = h.SetAsk(r.Context(), r.PathValue("id"), *body.Ask); err != nil {
				writeErr(w, err)
				return
			}
		}
		writeJSON(w, 200, st)
	})
	mux.HandleFunc("GET /usage", func(w http.ResponseWriter, r *http.Request) {
		var since time.Time
		if v := r.URL.Query().Get("since"); v != "" {
			t, err := time.Parse(time.RFC3339Nano, v)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": "since: an RFC 3339 time"})
				return
			}
			since = t
		}
		seats, err := h.SeatsUsage(since)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, 200, map[string]any{"since": r.URL.Query().Get("since"), "seats": seats})
	})
	mux.HandleFunc("GET /sessions/{id}/usage", func(w http.ResponseWriter, r *http.Request) {
		u, err := h.SessionUsage(r.PathValue("id"))
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, 200, u)
	})
	mux.HandleFunc("GET /seats/{seat}/archived", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]any{"sessions": h.ArchivedSessions(r.PathValue("seat"))})
	})
	mux.HandleFunc("POST /sessions/{id}/restore", func(w http.ResponseWriter, r *http.Request) {
		st, err := h.Restore(r.PathValue("id"))
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, 200, st)
	})
	mux.HandleFunc("DELETE /sessions/{id}", func(w http.ResponseWriter, r *http.Request) {
		del := h.Archive
		if r.URL.Query().Get("purge") == "1" { // delete an archived session for good
			del = h.Purge
		}
		if err := del(r.PathValue("id")); err != nil {
			writeErr(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /sessions/{id}/logs", func(w http.ResponseWriter, r *http.Request) {
		n, _ := strconv.Atoi(r.URL.Query().Get("lines"))
		if n <= 0 || n > 5000 {
			n = 200
		}
		lines, err := h.LogTail(r.PathValue("id"), n)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, 200, map[string]any{"lines": lines})
	})
	if token == "" {
		return mux
	}
	want := []byte("Bearer " + token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/health" && !strings.HasPrefix(r.URL.Path, "/mcp/s/") && subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), want) != 1 {
			if pipelinePath(r.URL.Path) {
				writeJSON(w, http.StatusUnauthorized, map[string]any{"schema": "pipeline.error/1", "code": "unauthorized", "message": "bearer token required", "retryable": false, "details": map[string]any{}})
			} else {
				writeJSON(w, http.StatusUnauthorized, map[string]any{"code": "unauthorized", "message": "bearer token required"})
			}
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, err error) {
	code, status := "error", http.StatusInternalServerError
	switch {
	case errors.Is(err, chat.ErrNotFound):
		code, status = "not_found", http.StatusNotFound
	case errors.Is(err, ErrConflict):
		code, status = "conflict", http.StatusConflict
	case errors.Is(err, ErrLimit):
		code, status = "session_limit", http.StatusConflict
	case errors.Is(err, ErrMaintenance):
		code, status = "maintenance_hold", http.StatusConflict
	case errors.Is(err, chat.ErrBusy):
		code, status = "run_active", http.StatusConflict
	case strings.Contains(err.Error(), "lease"):
		code, status = "lease", http.StatusConflict
	}
	writeJSON(w, status, map[string]any{"code": code, "message": err.Error()})
}

func pipelinePath(path string) bool {
	return path == "/policy" || strings.HasPrefix(path, "/policy/") || path == "/decisions" || strings.HasPrefix(path, "/decisions/") || path == "/events" || path == "/denials" || path == "/replays"
}
