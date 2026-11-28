package pipeline

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"
)

func respond(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
func apiError(w http.ResponseWriter, err error) {
	status := 500
	if errors.Is(err, ErrNotFound) {
		status = 404
	}
	if errors.Is(err, ErrConflict) {
		status = 409
	}
	respond(w, status, map[string]string{"error": err.Error()})
}
func decode(w http.ResponseWriter, r *http.Request, v any) error {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return err
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		return errors.New("expected one JSON object")
	}
	return nil
}
func query(r *http.Request) (Query, error) {
	v := r.URL.Query()
	q := Query{Seat: v.Get("seat"), Session: v.Get("session"), Run: v.Get("run"), Message: v.Get("message"), Class: v.Get("class")}
	for k, dst := range map[string]*int64{"after": &q.After, "before": &q.Before} {
		if s := v.Get(k); s != "" {
			n, err := strconv.ParseInt(s, 10, 64)
			if err != nil || n < 0 {
				return q, fmt.Errorf("invalid %s", k)
			}
			*dst = n
		}
	}
	if s := v.Get("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 || n > 1000 {
			return q, errors.New("limit must be 1..1000")
		}
		q.Limit = n
	}
	for k, dst := range map[string]*time.Time{"since": &q.Since, "until": &q.Until} {
		if s := v.Get(k); s != "" {
			var err error
			*dst, err = time.Parse(time.RFC3339Nano, s)
			if err != nil {
				return q, fmt.Errorf("invalid %s timestamp", k)
			}
		}
	}
	if q.Class != "" && !validKind(q.Class) {
		return q, errors.New("invalid class")
	}
	return q, nil
}
func (p *Processor) Register(mux *http.ServeMux) {
	mux.HandleFunc("GET /policy", func(w http.ResponseWriter, r *http.Request) { respond(w, 200, p.Policy()) })
	mux.HandleFunc("PUT /policy", func(w http.ResponseWriter, r *http.Request) {
		var b Bundle
		if err := decode(w, r, &b); err != nil {
			respond(w, 400, map[string]string{"error": err.Error()})
			return
		}
		if err := b.Validate(); err != nil {
			respond(w, 400, map[string]string{"error": err.Error()})
			return
		}
		b, err := p.Update(r.Context(), b)
		if err != nil {
			apiError(w, err)
			return
		}
		respond(w, 200, b)
	})
	mux.HandleFunc("GET /decisions", func(w http.ResponseWriter, r *http.Request) {
		q, err := query(r)
		if err != nil {
			respond(w, 400, map[string]string{"error": err.Error()})
			return
		}
		rows, err := p.Store.List(r.Context(), q)
		if err != nil {
			apiError(w, err)
			return
		}
		respond(w, 200, map[string]any{"decisions": rows})
	})
	mux.HandleFunc("GET /decisions/{id}", func(w http.ResponseWriter, r *http.Request) {
		d, err := p.Store.Get(r.Context(), r.PathValue("id"))
		if err != nil {
			apiError(w, err)
			return
		}
		respond(w, 200, d)
	})
	mux.HandleFunc("POST /decisions/{id}/feedback", func(w http.ResponseWriter, r *http.Request) {
		var f Feedback
		if err := decode(w, r, &f); err != nil {
			respond(w, 400, map[string]string{"error": err.Error()})
			return
		}
		if err := validateFeedback(f); err != nil {
			respond(w, 400, map[string]string{"error": err.Error()})
			return
		}
		f.DecisionID = r.PathValue("id")
		f, err := p.Store.Feedback(r.Context(), f)
		if err != nil {
			apiError(w, err)
			return
		}
		respond(w, 201, f)
	})
	mux.HandleFunc("GET /decisions/export", p.export)
	mux.HandleFunc("GET /decisions/events", p.events)
	mux.HandleFunc("GET /decisions/replay", p.replay)
	mux.HandleFunc("GET /denials", func(w http.ResponseWriter, r *http.Request) {
		ds, err := p.Store.Denials(r.Context(), r.URL.Query().Get("seat"))
		if err != nil {
			apiError(w, err)
			return
		}
		respond(w, 200, map[string]any{"denials": ds})
	})
}
func validateFeedback(f Feedback) error {
	if f.Verdict != "right" && f.Verdict != "wrong" {
		return errors.New("verdict must be right or wrong")
	}
	if f.Scope != "" && f.Scope != "log-only" {
		return errors.New("feedback supports only log-only scope; it never changes policy")
	}
	if len(f.Comment) > 4096 || len(f.Reasons) > 32 {
		return errors.New("feedback too large")
	}
	for k, v := range f.Corrected {
		ok := false
		switch k {
		case "kind":
			ok = validKind(v)
		case "urgency":
			ok = validUrgency(v)
		case "action":
			ok = v == "now" || v == "merge" || v == "hold" || v == "digest" || v == "file"
		case "transform":
			ok = v == "none" || v == "card" || v == "summary"
		case "topic":
			ok = len(v) <= 256
		}
		if !ok {
			return fmt.Errorf("invalid correction %s", k)
		}
	}
	return nil
}
func (p *Processor) export(w http.ResponseWriter, r *http.Request) {
	q, err := query(r)
	if err != nil {
		respond(w, 400, map[string]string{"error": err.Error()})
		return
	}
	q.Limit = 500
	rows, err := p.Store.List(r.Context(), q)
	if err != nil {
		apiError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Content-Disposition", `attachment; filename="pipeline-decisions.jsonl"`)
	enc := json.NewEncoder(w)
	for len(rows) > 0 {
		for _, d := range rows {
			if err = enc.Encode(d); err != nil {
				return
			}
		}
		q.Before = rows[len(rows)-1].Sequence
		rows, err = p.Store.List(r.Context(), q)
		if err != nil {
			p.log.Error("pipeline export interrupted", "err", err)
			return
		}
	}
}

// events is a separate SSE stream, resumable by database sequence. Slow clients
// consume no live-turn capacity. History lookup remains authoritative.
func (p *Processor) events(w http.ResponseWriter, r *http.Request) {
	q, err := query(r)
	if err != nil {
		respond(w, 400, map[string]string{"error": err.Error()})
		return
	}
	if last := r.Header.Get("Last-Event-ID"); last != "" {
		n, e := strconv.ParseInt(last, 10, 64)
		if e != nil || n < 0 {
			respond(w, 400, map[string]string{"error": "invalid Last-Event-ID"})
			return
		}
		q.After = n
	}
	q.Asc = true
	q.Before = 0
	q.Limit = 100
	rc := http.NewResponseController(w)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		rows, e := p.Store.List(r.Context(), q)
		if e != nil {
			return
		}
		_ = rc.SetWriteDeadline(time.Now().Add(10 * time.Second))
		if len(rows) == 0 {
			if _, e = fmt.Fprint(w, ": heartbeat\n\n"); e != nil {
				return
			}
		}
		for _, d := range rows {
			raw, _ := json.Marshal(map[string]any{"id": d.ID, "seat": d.Seat, "session": d.Session, "run_id": d.RunID, "message_id": d.MessageID})
			if _, e = fmt.Fprintf(w, "id: %d\nevent: pipeline.decision\ndata: %s\n\n", d.Sequence, raw); e != nil {
				return
			}
			q.After = d.Sequence
		}
		if rc.Flush() != nil {
			return
		}
		if len(rows) == q.Limit {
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

type Agreement struct {
	Compared int      `json:"compared"`
	Agreed   int      `json:"agreed"`
	Rate     *float64 `json:"rate"`
}

// replay reports agreement against the most recent owner feedback per decision.
// It does not reclassify from an excerpt or train/update policy.
func (p *Processor) replay(w http.ResponseWriter, r *http.Request) {
	q, err := query(r)
	if err != nil {
		respond(w, 400, map[string]string{"error": err.Error()})
		return
	}
	q.Limit = 500
	out := map[string]*Agreement{}
	for _, k := range []string{"kind", "urgency", "action", "transform", "topic"} {
		out[k] = &Agreement{}
	}
	reviewed := 0
	for {
		rows, e := p.Store.List(r.Context(), q)
		if e != nil {
			apiError(w, e)
			return
		}
		if len(rows) == 0 {
			break
		}
		for _, d := range rows {
			if len(d.Feedback) == 0 {
				continue
			}
			reviewed++
			f := d.Feedback[len(d.Feedback)-1]
			labels := map[string]string{"action": string(d.WouldDo.Action), "transform": d.WouldDo.Transform, "topic": d.WouldDo.Topic}
			for _, c := range d.Classified {
				labels[c.Facet] = c.Label
			}
			for k, a := range out {
				corrected, ok := f.Corrected[k]
				if ok {
					a.Compared++
					if corrected == labels[k] {
						a.Agreed++
					}
				} else if f.Verdict == "right" {
					a.Compared++
					a.Agreed++
				}
			}
		}
		q.Before = rows[len(rows)-1].Sequence
	}
	for _, a := range out {
		if a.Compared > 0 {
			rate := float64(a.Agreed) / float64(a.Compared)
			a.Rate = &rate
		}
	}
	respond(w, 200, map[string]any{"basis": "latest owner feedback against recorded shadow proposals; no reclassification or learning", "reviewed": reviewed, "facets": out})
}
