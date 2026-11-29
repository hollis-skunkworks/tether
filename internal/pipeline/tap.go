package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	wire "github.com/hollis-labs/libs/agent/pipeline"
	chatstream "github.com/hollis-labs/libs/ui/ui-go/chatstream"
	"github.com/hollis-skunkworks/seat-host/internal/pipelineeval"
)

const maxText = 64 << 10

type Processor struct {
	Store       *Store
	classifier  OutputClassifier
	log         *slog.Logger
	policy      atomic.Pointer[Bundle]
	policyMu    sync.Mutex
	offRevision atomic.Uint64
	ack         wire.Ack
	instance    string
	TextReader  func(context.Context, string, string, *string) (string, error)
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
	b, ack, err := s.LoadPolicy()
	if err != nil {
		_ = s.Close()
		return nil, err
	}
	p := &Processor{Store: s, classifier: RulesClassifier{}, log: log, stop: make(chan struct{}), ack: ack, instance: id("host_")}
	p.policy.Store(&b)
	p.offRevision.Store(0)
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
func ackFor(b Bundle, at time.Time) wire.Ack {
	n := 0
	for _, s := range b.Scopes {
		if s.Snapshot.ToolsRestricted {
			n++
		}
	}
	return wire.Ack{Schema: wire.AckSchema, AppliedRevision: b.Revision, AppliedDigest: b.Digest, AppliedAt: at, Effects: wire.AckEffects{Mode: b.Mode, Scopes: len(b.Scopes), RestrictedScopes: n}}
}
func (p *Processor) InstallPolicy(ctx context.Context, next wire.PolicyBundle, adopt bool) (wire.Ack, error) {
	p.policyMu.Lock()
	defer p.policyMu.Unlock()
	if next.Revision > math.MaxInt64 {
		return wire.Ack{}, problem("invalid_request", "revision exceeds supported integer range")
	}
	var current *wire.PolicyBundle
	if p.policy.Load().Revision > 0 {
		v := wire.PolicyBundle(*p.policy.Load())
		current = &v
	}
	replayed, err := wire.CheckReplacement(current, next, adopt)
	if err != nil {
		return wire.Ack{}, err
	}
	if replayed {
		a := p.ack
		a.Replayed = true
		return a, nil
	}
	var b Bundle
	_ = json.Unmarshal(raw(next), &b)
	a := ackFor(b, time.Now().UTC())
	err = p.Store.savePolicy(ctx, b, a, func() {
		if b.Mode == "off" {
			p.offRevision.Store(b.Revision)
		}
		p.policy.Store(&b)
		p.ack = a
	})
	return a, err
}
func (p *Processor) Update(ctx context.Context, b Bundle) (Bundle, error) {
	_, e := p.InstallPolicy(ctx, wire.PolicyBundle(b), false)
	return p.Policy(), e
}
func (p *Processor) Allows(name string) bool { return p == nil || p.Policy().Allows(name) }
func (p *Processor) HardTools() bool {
	if p == nil {
		return false
	}
	for _, s := range p.Policy().Scopes {
		if s.Snapshot.ToolsRestricted {
			return true
		}
	}
	return false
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
	startRevision      uint64
	conversation       string
	requiredRevision   uint64
	bundle             *Bundle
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
	at                                        time.Time
	completeness                              string
	call                                      string
}

func (p *Processor) Start(seat, session, run string, owner bool) *Trace {
	return p.StartTurn(seat, session, session, run, "", 0, owner)
}
func (p *Processor) StartRecovered(seat, session, sourceRun string) *Trace {
	return p.StartTurn(seat, session, session, "", sourceRun, 0, true)
}
func (p *Processor) StartTurn(seat, session, conversation, run, sourceRun string, required uint64, owner bool) *Trace {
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
	t := &Trace{p: p, seat: seat, session: session, run: run, sourceRun: sourceRun, startRevision: b.Revision, conversation: conversation, requiredRevision: required, bundle: b, owner: owner, q: make(chan observation, 128), wake: make(chan struct{}, 1), done: make(chan struct{})}
	p.workers.Add(1)
	go func() { defer p.workers.Done(); t.work() }()
	return t
}
func (t *Trace) Push(ev chatstream.Event, completeness ...string) {
	if t == nil || t.ended.Load() {
		return
	}
	b := t.p.policy.Load()
	if b.Mode == "off" || (t.p.offRevision.Load() > 0 && t.startRevision <= t.p.offRevision.Load()) {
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
	o := observation{verb: ev.Verb, message: ev.MessageID, part: ev.PartID, kind: ev.Kind, text: strings.Clone(txt), role: ev.Role, approval: ev.ApprovalID, length: n, bundle: t.bundle, at: ev.Time}
	if ev.Verb == chatstream.VerbMessageEnd && len(completeness) > 0 {
		o.completeness = completeness[0]
	}
	select {
	case t.q <- o:
	default:
		t.lost.Add(1)
	}
}

// Card records semantic card calls without retaining request arguments.
func (t *Trace) Card(name string, callID ...string) {
	if t == nil || t.ended.Load() {
		return
	}
	t.observed.Add(1)
	hint := "card"
	if name == "card_ask" {
		hint = "question"
	}
	key := ""
	if len(callID) > 0 {
		key = callID[0]
	}
	o := observation{verb: "pipeline.card", kind: hint, text: name, bundle: t.bundle, call: key, at: time.Now().UTC()}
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
		if t.disabled.Load() || t.p.policy.Load().Mode == "off" || (t.p.offRevision.Load() > 0 && t.startRevision <= t.p.offRevision.Load()) {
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
	subject       wire.Subject
	completeness  string
	at            time.Time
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
		if t.disabled.Load() || t.p.policy.Load().Mode == "off" || (t.p.offRevision.Load() > 0 && t.startRevision <= t.p.offRevision.Load()) {
			t.stats.SuppressedDecisions++
			t.gap(m.id, "off")
			return
		}
		if t.lost.Load() > 0 || m.oversized {
			t.stats.DroppedDecisions++
			reason := "overload"
			if m.oversized {
				reason = "oversize"
			}
			t.gap(m.id, reason)
			tainted = true
			return
		}
		if m.at.IsZero() {
			m.at = time.Now().UTC()
		}
		m.at = m.at.UTC()
		if m.completeness == "" {
			m.completeness = "complete"
		}
		if t.sourceRun != "" && m.completeness == "complete" {
			m.completeness = "recovered"
		}
		if m.subject.Kind == "" {
			m.subject = wire.Subject{Kind: "message", Key: m.id}
		}
		in := Input{Seat: t.seat, Text: m.text.String(), Hint: hint, Length: m.length, ToolCalls: m.tools, OwnerReply: t.owner}
		started := time.Now()
		d := pipelineeval.Decide(t.p.classifier, wire.PolicyBundle(*m.bundle), in, pipelineeval.Subject{Seat: t.seat, Session: t.session, Conversation: t.conversation, Run: t.run, SourceRun: t.sourceRun, Message: m.id, Subject: m.subject, Parts: m.parts, Completeness: m.completeness, ObservedAt: m.at, RequiredRevision: t.requiredRevision})
		elapsed := time.Since(started).Microseconds()
		if d.MustSurface && d.WouldDo.Action != "now" {
			t.stats.InvariantViolations++
			t.stats.DroppedDecisions++
			t.p.log.Error("pipeline invariant violation", "run", t.run, "message", m.id)
			return
		}

		// Serialize the final off check and persistence with policy publication.
		// This mutex is on the worker only, never the live stream.
		t.p.policyMu.Lock()
		// Off also cancels work that was already in classification.
		if t.p.policy.Load().Mode == "off" || (t.p.offRevision.Load() > 0 && t.startRevision <= t.p.offRevision.Load()) {
			t.p.policyMu.Unlock()
			t.stats.SuppressedDecisions++
			t.gap(m.id, "off")
			return
		}
		if t.lost.Load() > 0 {
			t.p.policyMu.Unlock()
			t.stats.DroppedDecisions++
			tainted = true
			t.gap(m.id, "overload")
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_, inserted, err := t.p.Store.Observe(ctx, d)
		cancel()
		t.p.policyMu.Unlock()
		if err != nil {
			t.stats.DroppedDecisions++
			reason := "store_error"
			if errors.Is(err, ErrIdentityConflict) {
				reason = "tainted"
			}
			t.gap(m.id, reason)
			t.p.log.Error("pipeline decision dropped", "run", t.run, "err", err)
			return
		}
		if !inserted {
			t.stats.SuppressedDecisions++
			return
		}
		t.stats.Decisions++
		t.stats.Actions[string(d.WouldDo.Action)]++
		t.stats.ClassifyUS = append(t.stats.ClassifyUS, elapsed)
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
			if msg != nil {
				msg.at = o.at
				msg.completeness = o.completeness
			}
			flush()
			ignored = false
		case chatstream.VerbApprovalRequest, chatstream.VerbRunError, "pipeline.card":
			hint := "approval"
			key := o.approval
			if key == "" {
				key = o.part
			}
			if o.verb == chatstream.VerbRunError {
				if msg != nil {
					msg.completeness = "errored"
					msg.at = o.at
					flush()
				}
				hint = "error"
				key = "error"
			}
			if o.verb == "pipeline.card" {
				hint = o.kind
				key = o.call
				if key == "" {
					t.gap("", "tainted")
					return
				}
			}
			kind := hint
			if o.verb == "pipeline.card" {
				kind = "card"
			}
			m := &message{subject: wire.Subject{Kind: kind, Key: key}, bundle: o.bundle, length: o.length, at: o.at, oversized: o.length > maxText}
			m.text.WriteString(o.text)
			submit(m, hint)
		case chatstream.VerbRunFinish, chatstream.VerbRunAbort:
			if msg != nil {
				msg.completeness = "aborted"
				msg.at = o.at
			}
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
					if msg != nil {
						msg.completeness = "aborted"
					}
					flush()
					if t.lost.Load() > 0 && !tainted {
						t.stats.DroppedDecisions++
						t.gap("", "overload")
					}
					return
				}
			}
		}
	}
}

func (t *Trace) gap(message, reason string) {
	var run *string
	if t.run != "" {
		run = &t.run
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if e := t.p.Store.Gap(ctx, wire.Gap{Schema: wire.GapSchema, ID: id("gap_"), At: time.Now().UTC(), Seat: t.seat, Session: t.session, RunID: run, MessageID: message, Reason: reason}); e != nil {
		t.p.log.Error("pipeline gap persistence failed", "err", e)
	}
}
func (p *Processor) Deny(ctx context.Context, seat, session, run, tool, transport string, b Bundle, details ...DenialDetails) error {
	if p == nil {
		return errors.New("pipeline unavailable")
	}
	enforcement := "call-deny"
	if transport == "native-permission" {
		transport = "native"
		enforcement = "permission-deny"
	}
	if transport == "mcp" {
		transport = "mcp-proxy"
	}
	snap := b.Resolve(seat, session, time.Now())
	d := DenialDetails{}
	if len(details) > 0 {
		d = details[0]
	}
	if d.SnapshotID == "" {
		d.SnapshotID = snap.Snapshot.ID
	}
	if d.Enforcement != "" {
		enforcement = d.Enforcement
	}
	return p.Store.Deny(ctx, Denial{Schema: wire.DenialSchema, ID: id("deny_"), At: time.Now().UTC(), Runtime: "seat-host", Seat: seat, Session: session, ConversationID: d.Conversation, CallID: d.Call, RunID: run, Tool: tool, Transport: transport, Enforcement: enforcement, SnapshotID: d.SnapshotID, PolicyRevision: b.Revision, Reason: "tool is outside the active context's tools_only"})
}

type DenialDetails struct{ Conversation, Call, Enforcement, SnapshotID string }
