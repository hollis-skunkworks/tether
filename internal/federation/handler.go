package federation

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"

	"github.com/hollis-skunkworks/seat-host/internal/messaging"
)

// Handler serves the peer routes, and nothing else, for the -peer-addr listener:
//
//	GET  /peer/seats     this host's seats (bare ids)
//	POST /peer/messages  one messaging.Envelope; answers a messaging.Result
//
// Every route needs a listed peer's accept token. The sender is <envelope.from>@<the instance
// that token belongs to>; the message then goes through this host's own router and guards.
func Handler(p *Peers, router *messaging.Router, dir messaging.Directory) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /peer/seats", func(w http.ResponseWriter, r *http.Request) {
		out := []Seat{}
		for _, s := range dir.Seats() {
			out = append(out, Seat{ID: s.ID, Name: firstNonEmpty(s.Display, s.ID), Summary: s.Summary, Shape: s.Kind,
				SessionOpen: s.State != messaging.StateNoSession && s.State != messaging.StateOffline})
		}
		writeJSON(w, http.StatusOK, map[string]any{"instance": p.Instance(), "seats": out})
	})
	mux.HandleFunc("POST /peer/messages", func(w http.ResponseWriter, r *http.Request) {
		instance := r.Context().Value(peerKey{}).(string)
		var e messaging.Envelope
		dec := json.NewDecoder(io.LimitReader(r.Body, 64<<10))
		if err := dec.Decode(&e); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": "body: a message envelope"})
			return
		}
		// The sender's instance comes from the token; a from that names one is refused, never trusted.
		if !validSeat(e.From) || e.Key == "" || len(e.Key) > 128 || len(e.ID) > 128 || len(e.Chain) > 128 ||
			len(e.ReplyTo) > 128 || e.To == "" || len(e.To) > 200 || (e.ToSession != "" && (len(e.ToSession) > 200 || !validSeat(e.ToSession))) {
			writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": "from must be a bare seat id; key, to required; to_session a session id"})
			return
		}
		// A sender that gives up waiting must not turn a local delivery into an unknown outcome.
		// The peer controls no part of the label: the name the recipient sees (framing and
		// meta.auto) is the authenticated seat@instance; any display name in the body is ignored.
		from := e.From + "@" + instance
		res, err := router.Receive(context.WithoutCancel(r.Context()), messaging.Request{
			From: messaging.Caller{Seat: from, Display: from},
			To:   e.To, Text: e.Text, Ref: e.Ref, ReplyTo: e.ReplyTo, Session: e.ToSession,
			Key: e.Key, Origin: e.ID, Hop: e.Hop, Depth: e.Depth, Chain: e.Chain,
		})
		if err != nil {
			// Not saved, so not accepted: the sender retries with the same key.
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"code": "not_saved", "message": "the message could not be saved; retry with the same key"})
			return
		}
		writeJSON(w, http.StatusOK, res)
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		instance, ok := p.Authenticate(r)
		if !ok {
			// One answer for a missing, wrong or unlisted token: nothing about which.
			writeJSON(w, http.StatusUnauthorized, map[string]any{"code": "unauthorized", "message": "peer token required"})
			return
		}
		mux.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), peerKey{}, instance)))
	})
}

type peerKey struct{}

func firstNonEmpty(v ...string) string {
	for _, s := range v {
		if strings.TrimSpace(s) != "" {
			return s
		}
	}
	return ""
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
