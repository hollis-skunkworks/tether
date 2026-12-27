package host

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
	libauth "github.com/hollis-labs/libs/security/auth"

	"github.com/hollis-skunkworks/tether/internal/seats"
)

// SessionHandler serves the session protocol behind the Substrate guard.
func (h *Host) SessionHandler(chatHandler http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/chat/v1/", http.StripPrefix("/chat/v1", chatHandler))
	// The agents' view of the Surface app's MCP endpoint; authenticated per session, not by token.
	mux.HandleFunc("POST /session-mcp/{id}", h.mcpProxy)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		host, _ := os.Hostname()
		writeJSON(w, 200, map[string]any{"ok": true, "host": host, "version": Version, "principal_backfill": h.PrincipalBackfill()})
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
			Start: body.Start == nil || *body.Start, RequestID: body.ClientRequestID, OpenedBy: sessionOpener(r.Context())})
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
		// The body is optional, and a client may send fields this host does not know.
		var body seats.Choice
		if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
			writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": "body: {runtime?, model?, effort?}"})
			return
		}
		// The guard-verified caller is recorded as opened_by, so a launch grant can name it as owner.
		lo := LaunchOpts{OpenedBy: sessionOpener(r.Context())}
		if body != (seats.Choice{}) {
			lo.Choice = &body
		}
		st, err := h.OpenSessionWith(r.Context(), r.PathValue("seat"), lo)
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
	return mux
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
	case errors.Is(err, ErrLimit), errors.Is(err, ErrQueueFull):
		code, status = "session_limit", http.StatusConflict
	case errors.Is(err, ErrRecovery):
		code, status = "recovery_required", http.StatusConflict
	case errors.Is(err, ErrPrepared):
		code, status = "prepared", http.StatusConflict
	case errors.Is(err, ErrTurnConflict):
		code, status = "turn_conflict", http.StatusConflict
	case errors.Is(err, ErrInvalid):
		code, status = "invalid_request", http.StatusBadRequest
	case errors.Is(err, ErrMaintenance):
		code, status = "maintenance_hold", http.StatusConflict
	case errors.Is(err, chat.ErrBusy):
		code, status = "run_active", http.StatusConflict
	case strings.Contains(err.Error(), "lease"):
		code, status = "lease", http.StatusConflict
	}
	writeJSON(w, status, map[string]any{"code": code, "message": err.Error()})
}

// sessionOpener is the opened_by an owner, chat or MCP open records: the principal the guard verified
// (Verified true) on the caller's context and nothing else. It is "" with no guard, for an unverified
// principal (permissive mode), and for the synthetic principal an auth-off guard stamps
// (libauth.OffModePrincipalID, not verified) or the "anonymous" test namespace, so such an open belongs to
// no one. Kept separate from the launch Principal's helper so that one can change without moving opened_by.
func sessionOpener(ctx context.Context) string {
	p, ok := libauth.FromContext(ctx)
	if !ok || !p.Verified || !validOpener(p.ID) {
		return ""
	}
	return p.ID
}

// validOpener is false for an id that must never own a session through opened_by: empty, anonymous, or
// the auth-off synthetic operator. It is checked when the field is written and again when it is matched,
// so a record carrying such an id (hand-edited, or from a build without this check) reaches no one.
func validOpener(id string) bool {
	return id != "" && id != "anonymous" && id != libauth.OffModePrincipalID
}

// OpenSessionByCaller is OpenSession for an authenticated tool call (the MCP tether_session_launch): the
// guard-verified principal on ctx, if any, is recorded as opened_by, the same rule as the owner routes.
func (h *Host) OpenSessionByCaller(ctx context.Context, seatID string) (Status, error) {
	return h.OpenSessionWith(ctx, seatID, LaunchOpts{OpenedBy: sessionOpener(ctx)})
}
