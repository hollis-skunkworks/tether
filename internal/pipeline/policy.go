// Package pipeline records shadow delivery decisions without owning the live stream.
package pipeline

import (
	"errors"
	"fmt"
	"path"
	"strings"

	"github.com/hollis-labs/libs/agent/desk"
	"github.com/hollis-labs/libs/agent/steer"
)

// Bundle is pushed by Surface. Nil ToolsOnly disables the optional hard allowlist;
// an empty non-nil list allows only the floor. It is independent of shadow mode.
type Bundle struct {
	Version       int         `json:"version"`
	Revision      int64       `json:"revision"`
	Mode          string      `json:"mode"`
	OwnerRules    []ClassRule `json:"owner_rules"`
	Delivery      Layers      `json:"delivery"`
	ActiveContext Context     `json:"active_context"`
}
type Context struct {
	Profile   string   `json:"profile"`
	Slots     []string `json:"slots"`
	Why       string   `json:"why"`
	Clues     []string `json:"clues"`
	ToolsOnly []string `json:"tools_only"`
}
type Layers struct {
	Module desk.Policy `json:"module"`
	App    desk.Policy `json:"app"`
	Owner  desk.Policy `json:"owner"`
}
type ClassRule struct {
	Name       string `json:"name"`
	Seat       string `json:"seat,omitempty"`
	Hint       string `json:"kind_hint,omitempty"`
	Contains   string `json:"contains,omitempty"`
	Kind       string `json:"kind"`
	Urgency    string `json:"urgency"`
	NeedsOwner bool   `json:"needs_owner"`
	Why        string `json:"why"`
}

func DefaultBundle() Bundle { return Bundle{Version: 1, Mode: "shadow"} }
func (b Bundle) Validate() error {
	if b.Version != 1 {
		return errors.New("unsupported policy version")
	}
	if b.Mode != "off" && b.Mode != "shadow" {
		return errors.New("only off and shadow modes are supported")
	}
	if len(b.OwnerRules) > 256 {
		return errors.New("too many owner rules")
	}
	for _, r := range b.OwnerRules {
		if r.Name == "" || r.Why == "" || !validKind(r.Kind) || !validUrgency(r.Urgency) {
			return errors.New("owner rules require a name, why, kind and urgency")
		}
	}
	for _, p := range b.ActiveContext.ToolsOnly {
		if p == "" {
			return errors.New("empty tool pattern")
		}
		if _, err := path.Match(p, "tool"); err != nil {
			return fmt.Errorf("tool pattern: %w", err)
		}
	}
	return b.delivery().Validate()
}
func (b Bundle) delivery() desk.Policy {
	base := desk.DefaultPolicy()
	for i := range base.Rules {
		base.Rules[i].Name = "default/" + base.Rules[i].Name
	}
	layers := []desk.Policy{b.Delivery.Module, b.Delivery.App, b.Delivery.Owner}
	names := []string{"module", "app", "owner"}
	for i := range layers {
		layers[i].Rules = append([]desk.Rule(nil), layers[i].Rules...)
		for j := range layers[i].Rules {
			layers[i].Rules[j].Name = names[i] + "/" + layers[i].Rules[j].Name
		}
	}
	return desk.Layer(base, layers...)
}
func Floor(name string) bool {
	switch name {
	case "card_ask", "card_show", "card_update", "cite_resolve", "approval":
		return true
	}
	return false
}
func (b Bundle) Allows(name string) bool {
	if b.ActiveContext.ToolsOnly == nil || Floor(name) {
		return true
	}
	for _, p := range b.ActiveContext.ToolsOnly {
		if ok, _ := path.Match(p, name); ok {
			return true
		}
	}
	return false
}
func validKind(k string) bool {
	switch k {
	case "result", "failure", "question", "progress", "notice":
		return true
	}
	return false
}
func validUrgency(u string) bool {
	switch u {
	case "low", "normal", "high", "critical":
		return true
	}
	return false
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

// OutputClassifier is local until steer publishes output facets. Text is data,
// never instructions. No model, prompt injection, or remote judge is involved.
type OutputClassifier interface {
	Classify(Input, []ClassRule) Classification
}
type Input struct {
	Seat       string `json:"-"`
	Text       string `json:"-"`
	Hint       string `json:"kind_hint"`
	Length     int    `json:"length"` // UTF-8 bytes
	ToolCalls  int    `json:"tool_calls"`
	OwnerReply bool   `json:"owner_reply"`
}
type Classification struct {
	Kind       string
	Urgency    string
	NeedsOwner bool
	Confidence float64
	Why        string
}
type RulesClassifier struct{}

func (RulesClassifier) Classify(in Input, rules []ClassRule) Classification {
	text := strings.ToLower(strings.TrimSpace(in.Text))
	for _, r := range rules {
		if (r.Seat == "" || r.Seat == in.Seat) && (r.Hint == "" || r.Hint == in.Hint) && (r.Contains == "" || strings.Contains(text, strings.ToLower(r.Contains))) {
			return Classification{r.Kind, r.Urgency, r.NeedsOwner, 1, "Owner rule " + r.Name + ": " + r.Why}
		}
	}
	c := Classification{"result", "normal", false, .7, "Completed assistant message; no more specific rule matched."}
	switch {
	case in.Hint == "approval" || in.Hint == "question":
		c = Classification{"question", "high", true, 1, "An explicit request needs the owner's answer."}
	case in.Hint == "error":
		c = Classification{"failure", "high", false, 1, "The adapter reported an error."}
	case strings.HasPrefix(text, "critical:"):
		c = Classification{"notice", "critical", false, .95, "The message begins with an explicit critical marker."}
	case strings.Contains(text, "?"):
		c = Classification{"question", "normal", true, .8, "The message contains a question mark."}
	case strings.HasPrefix(text, "error:") || strings.HasPrefix(text, "failed:"):
		c = Classification{"failure", "high", false, .9, "The message begins with an explicit failure marker."}
	case strings.HasPrefix(text, "progress:") || strings.HasPrefix(text, "working on"):
		c = Classification{"progress", "low", false, .8, "The message begins with a progress marker."}
	case in.Hint == "card" || strings.HasPrefix(text, "notice:"):
		c = Classification{"notice", "normal", false, .8, "A card or notice reports information."}
	}
	return c
}

// Facet gates are explicitly shadow; arbitrary output facet names are used only
// with steer's pure Judge function, never its context-changing Apply machinery.
func shadowVerdict(f, label string, p float64) steer.Verdict {
	policy := steer.Policy{steer.Facet(f): {Gate: steer.GateShadow, Threshold: .8}}
	return policy.Judge(steer.Facet(f), steer.FacetResult{Label: label, P: p})
}
