package pipeline

import (
	"crypto/rand"
	"encoding/hex"
	"strings"
	"time"

	"github.com/hollis-labs/libs/agent/desk"
	"github.com/hollis-labs/libs/agent/steer"
)

type Facet struct {
	Facet string        `json:"facet"`
	Label string        `json:"label"`
	P     float64       `json:"p"`
	Judge string        `json:"judge"`
	Alts  []string      `json:"alts"`
	Gate  steer.Verdict `json:"gate"`
}
type PolicyMatch struct {
	Name     string `json:"name"`
	Layer    string `json:"layer"`
	Rule     string `json:"rule"`
	Revision int64  `json:"revision"`
	Why      string `json:"why"`
}
type Proposal struct {
	Action    desk.Action `json:"action"`
	Transform string      `json:"transform"`
	Topic     string      `json:"topic,omitempty"`
	Release   string      `json:"release,omitempty"`
}
type Decision struct {
	SourceRunID string      `json:"source_run_id,omitempty"`
	Correlation string      `json:"correlation"`
	NeedsOwner  bool        `json:"needs_owner"`
	Version     int         `json:"version"`
	ID          string      `json:"id"`
	At          time.Time   `json:"at"`
	Mode        string      `json:"mode"`
	Seat        string      `json:"seat"`
	Session     string      `json:"session"`
	RunID       string      `json:"run_id"`
	MessageID   string      `json:"message_id"`
	PartIDs     []string    `json:"part_ids"`
	TextExcerpt string      `json:"text_excerpt"`
	Input       Input       `json:"input"`
	Classified  []Facet     `json:"classified"`
	Context     Context     `json:"context"`
	Policy      PolicyMatch `json:"policy"`
	WouldDo     Proposal    `json:"would_do"`
	Applied     *Proposal   `json:"applied"`
	MustSurface bool        `json:"must_surface"`
	Confidence  float64     `json:"confidence"`
	Feedback    []Feedback  `json:"feedback"`
	ClassifyUS  int64       `json:"classify_us"`
}
type Feedback struct {
	ID         string            `json:"id"`
	DecisionID string            `json:"decision_id"`
	At         time.Time         `json:"at"`
	Actor      string            `json:"actor"`
	Verdict    string            `json:"verdict"`
	Reasons    []string          `json:"reasons"`
	Corrected  map[string]string `json:"corrected"`
	Comment    string            `json:"comment"`
	Scope      string            `json:"scope"`
}

func id(prefix string) string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return prefix + hex.EncodeToString(b[:])
}
func excerpt(s string) string {
	r := []rune(s)
	if len(r) > 280 {
		r = r[:280]
	}
	return string(r)
}
func decide(classifier OutputClassifier, b Bundle, in Input, session, run, message string, parts []string) Decision {
	start := time.Now()
	c := classifier.Classify(in, b.OwnerRules)
	// Ground truth safety survives owner rules that relabel questions or errors.
	defaults := (RulesClassifier{}).Classify(in, nil)
	must := in.OwnerReply || in.Hint == "approval" || in.Hint == "error" || in.Hint == "question" || defaults.Kind == "question" || defaults.Kind == "failure" || defaults.Urgency == "critical" || c.NeedsOwner || c.Kind == "question" || c.Kind == "failure" || c.Urgency == "critical"
	policy := b.delivery()
	d := policy.Decide(desk.Item{Kind: desk.ItemKind(c.Kind), Urgency: urgency(c.Urgency), Source: in.Seat, Text: in.Text}, desk.State{Mode: b.ActiveContext.Profile}, false)
	if must {
		c.Why += " Must surface: owner reply, question, approval, failure, or critical output."
		d = desk.Decision{Action: desk.Now, Rule: "invariant/must-surface"}
	}
	layer, rule, ok := strings.Cut(d.Rule, "/")
	if !ok {
		layer = "default"
		rule = d.Rule
	}
	if d.Rule == "default" {
		if b.Delivery.Owner.Default != "" {
			layer = "owner"
		} else if b.Delivery.App.Default != "" {
			layer = "app"
		} else if b.Delivery.Module.Default != "" {
			layer = "module"
		}
	}
	release := "immediately"
	switch d.Action {
	case desk.Digest:
		release = "after " + policy.DigestEvery.String()
	case desk.Merge:
		release = "after " + policy.MergeWindow.String()
	case desk.Hold:
		release = "when the owner answers or after " + policy.HoldMax.String()
	case desk.File:
		release = "file only"
	}
	return Decision{Correlation: "run", NeedsOwner: c.NeedsOwner || defaults.NeedsOwner, Version: 1, ID: id("dec_"), At: time.Now().UTC(), Mode: "shadow", Seat: in.Seat, Session: session, RunID: run, MessageID: message, PartIDs: parts, TextExcerpt: excerpt(in.Text), Input: in,
		Classified: []Facet{{"kind", c.Kind, c.Confidence, "rules", []string{}, shadowVerdict("kind", c.Kind, c.Confidence)}, {"urgency", c.Urgency, c.Confidence, "rules", []string{}, shadowVerdict("urgency", c.Urgency, c.Confidence)}},
		Context:    b.ActiveContext, Policy: PolicyMatch{d.Rule, layer, rule, b.Revision, c.Why}, WouldDo: Proposal{Action: d.Action, Transform: "none", Release: release}, MustSurface: must, Confidence: c.Confidence, ClassifyUS: time.Since(start).Microseconds()}
}
