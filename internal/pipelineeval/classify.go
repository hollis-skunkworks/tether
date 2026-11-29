// Package pipelineeval computes shadow decisions and replays without IO.
package pipelineeval

import (
	"strings"

	wire "github.com/hollis-labs/libs/agent/pipeline"
)

type OutputClassifier interface {
	Classify(Input, []wire.ClassRule) Classification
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

func (RulesClassifier) Classify(in Input, rules []wire.ClassRule) Classification {
	text := strings.ToLower(strings.TrimSpace(in.Text))
	for _, r := range rules {
		if r.Enabled && (r.Seat == "" || r.Seat == in.Seat) && (r.KindHint == "" || r.KindHint == in.Hint) && (r.Contains == "" || strings.Contains(text, strings.ToLower(r.Contains))) {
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
