package pipelineeval

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/hollis-labs/libs/agent/desk"
	wire "github.com/hollis-labs/libs/agent/pipeline"
	"github.com/hollis-labs/libs/agent/steer"
)

var Basis = wire.Basis{Classifier: "rules/1", Delivery: "desk@v0.1.0", Steer: "v0.2.0"}

type Subject struct {
	Seat, Session, Conversation, Run, SourceRun, Message string
	Subject                                              wire.Subject
	Parts                                                []string
	Completeness                                         string
	ObservedAt                                           time.Time
	RequiredRevision                                     uint64
}

func TextHash(s string) string { h := sha256.Sum256([]byte(s)); return hex.EncodeToString(h[:]) }
func delivery(b wire.PolicyBundle, snapshot wire.ContextSnapshot) desk.Policy {
	base := desk.DefaultPolicy()
	for i := range base.Rules {
		base.Rules[i].Name = "default/" + base.Rules[i].Name
	}
	layers := []desk.Policy{b.Delivery.Module, b.Delivery.App, b.Delivery.Owner}
	names := []string{"module", "app", "owner"}
	if snapshot.Delivery != "" {
		layers = append(layers, b.Delivery.Named[snapshot.Delivery])
		names = append(names, "context")
	}
	for i := range layers {
		layers[i].Rules = append([]desk.Rule(nil), layers[i].Rules...)
		for j := range layers[i].Rules {
			layers[i].Rules[j].Name = names[i] + "/" + layers[i].Rules[j].Name
		}
	}
	return desk.Layer(base, layers...)
}
func urgency(u string) desk.Urgency {
	switch u {
	case "low":
		return desk.Low
	case "high":
		return desk.High
	case "critical":
		return desk.Critical
	}
	return desk.Normal
}
func Decide(classifier OutputClassifier, b wire.PolicyBundle, in Input, s Subject) wire.Decision {
	c := classifier.Classify(in, b.OwnerRules)
	defaults := (RulesClassifier{}).Classify(in, nil)
	reasons := []string{}
	if in.OwnerReply {
		reasons = append(reasons, "owner_reply")
	}
	if in.Hint == "approval" {
		reasons = append(reasons, "approval")
	}
	if in.Hint == "question" || defaults.Kind == "question" || c.Kind == "question" || c.NeedsOwner {
		reasons = append(reasons, "question")
	}
	if in.Hint == "error" || defaults.Kind == "failure" || c.Kind == "failure" {
		reasons = append(reasons, "failure")
	}
	if defaults.Urgency == "critical" || c.Urgency == "critical" {
		reasons = append(reasons, "critical")
	}
	scope := wire.ResolveScope(b, s.Seat, s.Session, s.ObservedAt)
	policy := delivery(b, scope.Snapshot)
	choice := policy.Decide(desk.Item{Kind: desk.ItemKind(c.Kind), Urgency: urgency(c.Urgency), Source: in.Seat, Text: in.Text}, desk.State{Mode: scope.Snapshot.Name}, false)
	if len(reasons) > 0 {
		choice = desk.Decision{Action: desk.Now, Rule: "invariant/must-surface"}
	}
	layer, rule, ok := strings.Cut(choice.Rule, "/")
	if !ok {
		layer = "default"
		rule = choice.Rule
	}
	if choice.Rule == "default" {
		if scope.Snapshot.Delivery != "" && b.Delivery.Named[scope.Snapshot.Delivery].Default != "" {
			layer = "context"
		} else if b.Delivery.Owner.Default != "" {
			layer = "owner"
		} else if b.Delivery.App.Default != "" {
			layer = "app"
		} else if b.Delivery.Module.Default != "" {
			layer = "module"
		}
	}
	release := "immediately"
	switch choice.Action {
	case desk.Digest:
		release = "after " + policy.DigestEvery.String()
	case desk.Merge:
		release = "after " + policy.MergeWindow.String()
	case desk.Hold:
		release = "when the owner answers or after " + policy.HoldMax.String()
	case desk.File:
		release = "file only"
	}
	text := []rune(in.Text)
	if len(text) > 280 {
		text = text[:280]
	}
	var run, source *string
	if s.Run != "" {
		run = &s.Run
	}
	if s.SourceRun != "" {
		source = &s.SourceRun
	}
	correlation := "run"
	if s.SourceRun != "" {
		correlation = "recovered"
	}
	facets := []wire.Facet{}
	gating := ""
	for _, v := range []struct{ name, label string }{{string(steer.FacetKind), c.Kind}, {string(steer.FacetUrgency), c.Urgency}} {
		p := b.Facets[v.name]
		if p.Gate != "off" {
			gating = v.name
		}
		facets = append(facets, wire.Facet{Facet: v.name, Label: v.label, P: c.Confidence, Judge: "rules/1", Alts: []wire.Alternative{}, Gate: wire.Gate{Gate: p.Gate, Outcome: "record", Threshold: p.Threshold}})
	}
	confidence := c.Confidence
	if s.Completeness == "aborted" {
		confidence = min(confidence, .5)
	}
	return wire.Decision{Schema: wire.DecisionSchema, ID: wire.DecisionID(s.Seat, s.Session, s.Conversation, s.Run, s.Subject), ObservedAt: s.ObservedAt, CreatedAt: s.ObservedAt, Mode: "shadow", Seat: s.Seat, Session: s.Session, ConversationID: s.Conversation, RunID: run, SourceRunID: source, Correlation: correlation, Subject: s.Subject, MessageID: s.Message, PartIDs: append([]string{}, s.Parts...), Completeness: s.Completeness, Output: wire.Output{Excerpt: string(text), Chars: utf8.RuneCountInString(in.Text), SHA256: TextHash(in.Text), ToolCalls: in.ToolCalls, KindHint: in.Hint}, Classified: facets, Confidence: confidence, GatingFacet: gating, Context: wire.DecisionContext{SnapshotID: scope.Snapshot.ID, Name: scope.Snapshot.Name, Why: scope.Snapshot.Why, Scope: scope.Scope, RequiredRevision: s.RequiredRevision, Stale: b.Revision < s.RequiredRevision}, Policy: wire.DecisionPolicy{Revision: b.Revision, Digest: b.Digest, Layer: layer, Rule: rule, Why: c.Why}, WouldDo: wire.Outcome{Action: string(choice.Action), Transform: "none", Release: release}, MustSurface: len(reasons) > 0, MustSurfaceReasons: reasons, Basis: Basis}
}
