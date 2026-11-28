package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	chatstream "github.com/hollis-labs/libs/ui/ui-go/chatstream"
)

const maxText = 64 << 10

type Processor struct {
	Store       *Store
	classifier  OutputClassifier
	log         *slog.Logger
	policy      atomic.Pointer[Bundle]
	policyMu    sync.Mutex
	offRevision atomic.Int64
	mu          sync.Mutex
	closed      bool
	stop        chan struct{}
	workers     sync.WaitGroup
}

func New(path string, log *slog.Logger) (*Processor, error) {
	if log == nil {
		log = slog.Default()
	}
	s, err := Open(path)
	if err != nil {
		return nil, err
	}
	b, err := s.LoadPolicy()
	if err != nil {
		_ = s.Close()
		return nil, err
	}
	p := &Processor{Store: s, classifier: RulesClassifier{}, log: log, stop: make(chan struct{})}
	p.policy.Store(&b)
	p.offRevision.Store(-1)
	if b.Mode == "off" {
		p.offRevision.Store(b.Revision)
	}
	return p, nil
}
func (p *Processor) Policy() Bundle {
	raw, _ := json.Marshal(p.policy.Load())
	var b Bundle
	_ = json.Unmarshal(raw, &b)
	return b
}
func (p *Processor) Update(ctx context.Context, b Bundle) (Bundle, error) {
	if err := b.Validate(); err != nil {
		return b, err
	}
	p.policyMu.Lock()
	defer p.policyMu.Unlock()
	if b.Revision != p.policy.Load().Revision {
		return b, ErrConflict
	}
	b.Revision++
	// Deep copy before publishing immutable slices supplied by a caller.
	raw, _ := json.Marshal(b)
	var frozen Bundle
	_ = json.Unmarshal(raw, &frozen)
	b = frozen
	if err := p.Store.SavePolicy(ctx, b); err != nil {
		return b, err
	}
	if b.Mode == "off" {
		p.offRevision.Store(b.Revision)
	}
	p.policy.Store(&b)
	return p.Policy(), nil
}
func (p *Processor) Allows(name string) bool { return p == nil || p.policy.Load().Allows(name) }
func (p *Processor) HardTools() bool {
	return p != nil && p.policy.Load().ActiveContext.ToolsOnly != nil
}
func (p *Processor) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	close(p.stop)
	p.mu.Unlock()
	p.workers.Wait()
	return p.Store.Close()
}

// Trace has a bounded inbox for one run. Push copies only immutable scalar
// fields, never retains provider metadata, performs IO, or waits for a worker.
// Its producer is serialized by turn.mu. Finish is safe from any goroutine.
type Trace struct {
	p                  *Processor
	seat, session, run string
	sourceRun          string
	startRevision      int64
	owner              bool
	q                  chan observation
	wake               chan struct{}
	done               chan struct{}
	ended              atomic.Bool
	observed           atomic.Int64
	messageOpen        atomic.Bool
	ignored            bool
	lost               atomic.Int64
	disabled           atomic.Bool
	denials            atomic.Int64
	stats              Stats // worker-owned until done closes
}
type Stats struct {
	ObservedMessages    int64          `json:"observed_messages"`
	SuppressedDecisions int            `json:"suppressed_decisions"`
	Decisions           int            `json:"decisions"`
	DroppedDecisions    int            `json:"dropped_decisions"`
	DroppedEvents       int64          `json:"dropped_events"`
	AllowlistDenials    int64          `json:"allowlist_denials"`
	ClassifyUS          []int64        `json:"classify_us"`
	Actions             map[string]int `json:"actions"`
	InvariantViolations int            `json:"invariant_violations"`
}
type observation struct {
	verb                                      chatstream.Verb
	message, part, kind, text, role, approval string
	length                                    int
	bundle                                    *Bundle
}

func (p *Processor) Start(seat, session, run string, owner bool) *Trace {
	return p.start(seat, session, run, "", owner)
}
func (p *Processor) StartRecovered(seat, session, sourceRun string) *Trace {
	return p.start(seat, session, "", sourceRun, true)
}
func (p *Processor) start(seat, session, run, sourceRun string, owner bool) *Trace {
	if p == nil {
		return nil
	}
	b := p.policy.Load()
	if b.Mode == "off" {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}
	t := &Trace{p: p, seat: seat, session: session, run: run, sourceRun: sourceRun, startRevision: b.Revision, owner: owner, q: make(chan observation, 128), wake: make(chan struct{}, 1), done: make(chan struct{})}
	p.workers.Add(1)
	go func() { defer p.workers.Done(); t.work() }()
	return t
}
func (t *Trace) Push(ev chatstream.Event) {
	if t == nil || t.ended.Load() {
		return
	}
	b := t.p.policy.Load()
	if b.Mode == "off" || t.startRevision <= t.p.offRevision.Load() {
		t.disabled.Store(true)
		return
	}
	switch ev.Verb {
	case chatstream.VerbMessageStart:
		if t.messageOpen.Swap(false) {
			t.observed.Add(1)
		}
		t.ignored = ev.Role != "" && ev.Role != "assistant"
		t.messageOpen.Store(!t.ignored)
	case chatstream.VerbPartStart:
		if !t.ignored {
			t.messageOpen.Store(true)
		}
	case chatstream.VerbMessageEnd:
		if t.messageOpen.Swap(false) {
			t.observed.Add(1)
		}
		t.ignored = false
	case chatstream.VerbApprovalRequest:
		t.observed.Add(1)
	case chatstream.VerbRunError:
		t.observed.Add(1)
	}
	txt := ev.Text
	if ev.Verb == chatstream.VerbRunError {
		txt = ev.Message
	}
	if ev.Verb == chatstream.VerbApprovalRequest {
		txt = ev.Reason
	}
	n := len(txt)
	if n > maxText {
		txt = txt[:maxText]
	}
	o := observation{verb: ev.Verb, message: ev.MessageID, part: ev.PartID, kind: ev.Kind, text: strings.Clone(txt), role: ev.Role, approval: ev.ApprovalID, length: n, bundle: b}
	select {
	case t.q <- o:
	default:
		t.lost.Add(1)
	}
}

// Card records semantic card calls without retaining request arguments.
func (t *Trace) Card(name string) {
	if t == nil || t.ended.Load() {
		return
	}
	t.observed.Add(1)
	hint := "card"
	if name == "card_ask" {
		hint = "question"
	}
	o := observation{verb: "pipeline.card", kind: hint, text: name, bundle: t.p.policy.Load()}
	select {
	case t.q <- o:
	default:
		t.lost.Add(1)
	}
}
func (t *Trace) Denied() {
	if t != nil {
		t.denials.Add(1)
	}
}
func (t *Trace) Finish() {
	if t != nil {
		t.ended.Store(true)
		if t.messageOpen.Swap(false) {
			t.observed.Add(1)
		}
		select {
		case t.wake <- struct{}{}:
		default:
		}
	}
}
func (t *Trace) Stats() Stats {
	if t == nil {
		return Stats{}
	}
	t.Finish()
	<-t.done
	s := t.stats
	s.ObservedMessages = t.observed.Load()
	missing := int(s.ObservedMessages) - s.Decisions - s.DroppedDecisions - s.SuppressedDecisions
	if missing > 0 {
		if t.disabled.Load() || t.p.policy.Load().Mode == "off" || t.startRevision <= t.p.offRevision.Load() {
			s.SuppressedDecisions += missing
		} else {
			s.DroppedDecisions += missing
		}
	}
	s.DroppedEvents = t.lost.Load()
	s.AllowlistDenials = t.denials.Load()
	return s
}

type message struct {
	id            string
	text          strings.Builder
	length, tools int
	parts         []string
	oversized     bool
	bundle        *Bundle
}

func (t *Trace) work() {
	defer close(t.done)
	t.stats.Actions = map[string]int{}
	var msg *message
	kinds := map[string]string{}
	ignored := false
	tainted := false
	submit := func(m *message, hint string) {
		if m == nil {
			return
		}
		if t.disabled.Load() || t.p.policy.Load().Mode == "off" || t.startRevision <= t.p.offRevision.Load() {
			t.stats.SuppressedDecisions++
			return
		}
		if t.lost.Load() > 0 || m.oversized {
			t.stats.DroppedDecisions++
			tainted = true
			return
		}
		in := Input{Seat: t.seat, Text: m.text.String(), Hint: hint, Length: m.length, ToolCalls: m.tools, OwnerReply: t.owner}
		d := decide(t.p.classifier, *m.bundle, in, t.session, t.run, m.id, m.parts)
		if d.MustSurface && d.WouldDo.Action != "now" {
			t.stats.InvariantViolations++
			t.stats.DroppedDecisions++
			t.p.log.Error("pipeline invariant violation", "run", t.run, "message", m.id)
			return
		}
		if t.run == "" {
			d.SourceRunID = t.sourceRun
			d.Correlation = "session-message-time"
		}
		// Serialize the final off check and persistence with policy publication.
		// This mutex is on the worker only, never the live stream.
		t.p.policyMu.Lock()
		// Off also cancels work that was already in classification.
		if t.p.policy.Load().Mode == "off" || t.startRevision <= t.p.offRevision.Load() {
			t.p.policyMu.Unlock()
			t.stats.SuppressedDecisions++
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		err := t.p.Store.Save(ctx, d)
		cancel()
		t.p.policyMu.Unlock()
		if err != nil {
			t.stats.DroppedDecisions++
			t.p.log.Error("pipeline decision dropped", "run", t.run, "err", err)
			return
		}
		t.stats.Decisions++
		t.stats.Actions[string(d.WouldDo.Action)]++
		t.stats.ClassifyUS = append(t.stats.ClassifyUS, d.ClassifyUS)
	}
	flush := func() {
		if msg != nil {
			submit(msg, "assistant_text")
			msg = nil
		}
		clear(kinds)
	}
	consume := func(o observation) {
		switch o.verb {
		case chatstream.VerbMessageStart:
			flush()
			ignored = o.role != "" && o.role != "assistant"
			if !ignored {
				msg = &message{id: o.message, bundle: o.bundle}
			}
		case chatstream.VerbPartStart:
			kinds[o.part] = o.kind
			if ignored {
				return
			}
			if msg == nil {
				msg = &message{id: o.message, bundle: o.bundle}
				if msg.id == "" {
					msg.id = t.run + ":assistant"
				}
			}
			msg.parts = append(msg.parts, o.part)
			if o.kind == string(chatstream.PartToolCall) {
				msg.tools++
			}
		case chatstream.VerbPartDelta:
			if ignored || kinds[o.part] != string(chatstream.PartText) {
				return
			}
			if msg == nil {
				return
			}
			msg.length += o.length
			if msg.text.Len()+o.length > maxText {
				msg.oversized = true
				return
			}
			msg.text.WriteString(o.text)
		case chatstream.VerbMessageEnd:
			flush()
			ignored = false
		case chatstream.VerbApprovalRequest, chatstream.VerbRunError, "pipeline.card":
			hint := "approval"
			key := o.approval
			if key == "" {
				key = o.part
			}
			if o.verb == chatstream.VerbRunError {
				hint = "error"
				key = "error"
			}
			if o.verb == "pipeline.card" {
				hint = o.kind
				key = id("card_")
			}
			m := &message{id: t.run + ":" + hint + ":" + key, bundle: o.bundle, length: o.length}
			m.text.WriteString(o.text)
			submit(m, hint)
		case chatstream.VerbRunFinish, chatstream.VerbRunAbort:
			flush()
		}
	}
	for {
		select {
		case o := <-t.q:
			consume(o)
		case <-t.wake:
		case <-t.p.stop:
			// Shutdown is off the wire; drain accepted observations before closing DB.
			t.ended.Store(true)
		}
		if t.ended.Load() {
			for {
				select {
				case o := <-t.q:
					consume(o)
				default:
					flush()
					if t.lost.Load() > 0 && !tainted {
						t.stats.DroppedDecisions++
					}
					return
				}
			}
		}
	}
}

// Deny logs every enforcement decision synchronously on the tool-request path,
// outside turn.push. Failure is returned so callers can report the audit failure.
func (p *Processor) Deny(ctx context.Context, seat, session, run, tool, transport string, b Bundle) error {
	if p == nil {
		return errors.New("pipeline unavailable")
	}
	p.log.Warn("context tool denied", "seat", seat, "session", session, "run", run, "tool", tool, "transport", transport, "context", b.ActiveContext.Profile, "revision", b.Revision)
	return p.Store.Deny(ctx, Denial{ID: id("deny_"), At: time.Now().UTC(), Seat: seat, Session: session, RunID: run, Tool: tool, Transport: transport, Context: b.ActiveContext.Profile, Revision: b.Revision, Reason: "tool is outside active_context.tools_only"})
}
