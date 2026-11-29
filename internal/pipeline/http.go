package pipeline

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"time"

	wire "github.com/hollis-labs/libs/agent/pipeline"
)

func respond(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
func apiError(w http.ResponseWriter, err error) {
	var p *wire.Error
	if !errors.As(err, &p) {
		p = problem("unavailable", "pipeline storage unavailable")
		p.Retryable = true
	}
	respond(w, p.StatusCode(), p)
}
func decode(w http.ResponseWriter, r *http.Request, v any) error {
	data, e := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if e != nil {
		return problem("payload_too_large", "request exceeds 1 MiB")
	}
	if e = wire.Decode(data, v); e != nil {
		if _, ok := v.(*wire.FeedbackRequest); ok {
			var scope struct {
				Scope string `json:"scope"`
			}
			if json.Unmarshal(data, &scope) == nil && scope.Scope != "log-only" {
				return problem("scope_unsupported", "feedback supports only log-only scope")
			}
		}
		return e
	}
	return nil
}
func query(r *http.Request) (Query, error) {
	v := r.URL.Query()
	q := Query{Seat: v.Get("seat"), Session: v.Get("session"), Conversation: v.Get("conversation"), Runs: v["run"], Messages: v["message"], Class: v.Get("kind"), Urgency: v.Get("urgency"), Action: v.Get("action"), Subject: v.Get("subject"), Completeness: v.Get("completeness"), Feedback: v.Get("feedback"), Context: v.Get("context"), Limit: 100}
	bad := func(s string) (Query, error) { return q, problem("invalid_request", s) }
	if len(q.Runs) > 50 || len(q.Messages) > 100 {
		return bad("too many run or message filters")
	}
	for k, dst := range map[string]*uint64{"after": &q.After, "before": &q.Before} {
		if s := v.Get(k); s != "" {
			n, e := strconv.ParseUint(s, 10, 63)
			if e != nil {
				return bad("invalid " + k)
			}
			*dst = n
		}
	}
	if s := v.Get("limit"); s != "" {
		n, e := strconv.Atoi(s)
		if e != nil || n < 1 || n > 500 {
			return bad("limit must be 1..500")
		}
		q.Limit = n
	}
	for k, dst := range map[string]*time.Time{"since": &q.Since, "until": &q.Until} {
		if s := v.Get(k); s != "" {
			t, e := time.Parse(time.RFC3339Nano, s)
			if e != nil {
				return bad("invalid " + k)
			}
			*dst = t
		}
	}
	if s := v.Get("must_surface"); s != "" {
		b, e := strconv.ParseBool(s)
		if e != nil {
			return bad("invalid must_surface")
		}
		q.MustSurface = &b
	}
	if s := v.Get("confidence_lt"); s != "" {
		n, e := strconv.ParseFloat(s, 64)
		if e != nil || math.IsNaN(n) || math.IsInf(n, 0) || n < 0 || n > 1 {
			return bad("invalid confidence_lt")
		}
		q.ConfidenceLT = &n
	}
	for k, allowed := range map[string][]string{"kind": {"result", "failure", "question", "progress", "notice"}, "urgency": {"low", "normal", "high", "critical"}, "action": {"now", "merge", "hold", "digest", "file"}, "subject": {"message", "approval", "error", "card"}, "completeness": {"complete", "aborted", "errored", "recovered"}, "feedback": {"none", "any", "right", "wrong"}} {
		if s := v.Get(k); s != "" {
			ok := false
			for _, x := range allowed {
				if x == s {
					ok = true
				}
			}
			if !ok {
				return bad("invalid " + k)
			}
		}
	}
	return q, nil
}
func (p *Processor) Register(mux *http.ServeMux) {
	mux.HandleFunc("GET /policy", func(w http.ResponseWriter, r *http.Request) {
		p.policyMu.Lock()
		b := p.Policy()
		a := p.ack
		p.policyMu.Unlock()
		if b.Revision == 0 {
			e := problem("unavailable", "no Surface policy has been applied; local shadow bootstrap is active")
			e.Details = map[string]any{"applied_revision": 0}
			apiError(w, e)
			return
		}
		respond(w, 200, wire.PolicyState{Schema: wire.PolicySchema, Writer: b.Writer, AppliedRevision: b.Revision, AppliedDigest: b.Digest, AppliedAt: a.AppliedAt, Bundle: wire.PolicyBundle(b)})
	})
	mux.HandleFunc("PUT /policy", func(w http.ResponseWriter, r *http.Request) {
		var b wire.PolicyBundle
		if e := decode(w, r, &b); e != nil {
			apiError(w, e)
			return
		}
		a, e := p.InstallPolicy(r.Context(), b, r.Header.Get("X-Adopt-Writer") == "true")
		if e != nil {
			apiError(w, e)
			return
		}
		respond(w, 200, a)
	})
	mux.HandleFunc("GET /decisions", func(w http.ResponseWriter, r *http.Request) {
		q, e := query(r)
		if e != nil {
			apiError(w, e)
			return
		}
		p.policyMu.Lock()
		page, e := p.Store.Page(r.Context(), q)
		p.policyMu.Unlock()
		if e != nil {
			apiError(w, e)
			return
		}
		respond(w, 200, page)
	})
	mux.HandleFunc("GET /decisions/{id}", func(w http.ResponseWriter, r *http.Request) {
		d, e := p.Store.Detail(r.Context(), r.PathValue("id"))
		if e != nil {
			apiError(w, e)
			return
		}
		respond(w, 200, d)
	})
	mux.HandleFunc("POST /decisions/{id}/feedback", func(w http.ResponseWriter, r *http.Request) {
		var f wire.FeedbackRequest
		if e := decode(w, r, &f); e != nil {
			apiError(w, e)
			return
		}
		out, e := p.Store.RecordFeedback(r.Context(), r.PathValue("id"), f)
		if e != nil {
			apiError(w, e)
			return
		}
		status := 201
		if out.Replayed {
			status = 200
		}
		respond(w, status, out)
	})
	mux.HandleFunc("GET /decisions/export", p.export)
	mux.HandleFunc("GET /decisions/events", p.events)
	mux.HandleFunc("GET /events", p.events)
	mux.HandleFunc("POST /replays", p.replay)
	mux.HandleFunc("GET /denials", func(w http.ResponseWriter, r *http.Request) {
		q, e := query(r)
		if e != nil {
			apiError(w, e)
			return
		}
		ds, e := p.Store.QueryDenials(r.Context(), q.Seat, q.Session, r.URL.Query().Get("tool"), q.Since, q.Before, q.Limit)
		if e != nil {
			apiError(w, e)
			return
		}
		respond(w, 200, wire.Denials{Denials: ds})
	})
}
func (p *Processor) export(w http.ResponseWriter, r *http.Request) {
	q, e := query(r)
	if e != nil {
		apiError(w, e)
		return
	}
	q.Limit = 500
	rows, e := p.Store.List(r.Context(), q)
	if e != nil {
		apiError(w, e)
		return
	}
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Content-Disposition", `attachment; filename="pipeline-decisions.jsonl"`)
	enc := json.NewEncoder(w)
	for len(rows) > 0 {
		for _, d := range rows {
			if enc.Encode(d) != nil {
				return
			}
		}
		q.Before = rows[len(rows)-1].Sequence
		rows, e = p.Store.List(r.Context(), q)
		if e != nil {
			p.log.Error("pipeline export interrupted", "err", e)
			return
		}
	}
}

// The global cursor is intentionally not filtered: a filter must never prevent
// a client from advancing across unrelated events or observing a policy change.
func (p *Processor) events(w http.ResponseWriter, r *http.Request) {
	q, e := query(r)
	if e != nil {
		apiError(w, e)
		return
	}
	if s := r.Header.Get("Last-Event-ID"); s != "" {
		q.After, e = strconv.ParseUint(s, 10, 63)
		if e != nil {
			apiError(w, problem("invalid_request", "invalid Last-Event-ID"))
			return
		}
	}
	p.policyMu.Lock()
	head, e := p.Store.Head(r.Context())
	b := p.Policy()
	p.policyMu.Unlock()
	if e != nil {
		apiError(w, e)
		return
	}
	rc := http.NewResponseController(w)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	write := func(ev wire.Event, durable bool) error {
		_ = rc.SetWriteDeadline(time.Now().Add(10 * time.Second))
		if durable {
			if _, e := fmt.Fprintf(w, "id: %d\n", ev.Seq); e != nil {
				return e
			}
		}
		_, e := fmt.Fprintf(w, "event: pipeline.event\ndata: %s\n\n", raw(ev))
		return e
	}
	// Hello is a snapshot, not an acknowledgment of replay. No SSE id prevents
	// reconnect after hello from skipping the still-undelivered backlog.
	if write(wire.Event{Schema: wire.EventSchema, Type: "hello", At: time.Now().UTC(), Hello: &wire.Hello{Head: head, PolicyRevision: b.Revision, PolicyDigest: b.Digest, Instance: p.instance}}, false) != nil {
		return
	}
	if rc.Flush() != nil {
		return
	}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		p.policyMu.Lock()
		events, e := p.Store.Events(r.Context(), q.After)
		p.policyMu.Unlock()
		if e != nil {
			return
		}
		for _, ev := range events {
			if write(ev, true) != nil {
				return
			}
			q.After = ev.Seq
		}
		if len(events) == 0 {
			_ = rc.SetWriteDeadline(time.Now().Add(10 * time.Second))
			if _, e = fmt.Fprint(w, ": heartbeat\n\n"); e != nil {
				return
			}
		}
		if rc.Flush() != nil {
			return
		}
		if len(events) >= 500 {
			continue
		}
		select {
		case <-r.Context().Done():
			return
		case <-p.stop:
			return
		case <-ticker.C:
		}
	}
}
