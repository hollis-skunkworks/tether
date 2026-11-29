package host

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	chatstream "github.com/hollis-labs/libs/ui/ui-go/chatstream"
	"github.com/hollis-labs/libs/ui/ui-go/chatstream/hubbind"
	"github.com/hollis-labs/libs/ui/ui-go/streamhub"
)

// SetHistoryLog supplies read-only replay access without Service.History:
// History reconciles conversations and can emit orphan termination events.
func (h *Host) SetHistoryLog(log streamhub.Log) {
	h.pipeline.TextReader = func(ctx context.Context, conversation, message string, run *string) (string, error) {
		head, e := log.Head(ctx, conversation)
		if e != nil {
			return "", e
		}
		active := false
		found := false
		kinds := map[string]string{}
		texts := map[string]string{}
		order := []string{}
		for rec, e := range log.After(ctx, conversation, head.PrunedThrough) {
			if e != nil {
				return "", e
			}
			if rec.Seq > head.Latest {
				break
			}
			ev, e := hubbind.Decode(rec)
			if e != nil {
				return "", e
			}
			switch ev.Verb {
			case chatstream.VerbMessageStart:
				active = ev.MessageID == message && ev.Role == "assistant" && (run == nil || ev.RunID == *run)
				if active {
					if found {
						return "", errors.New("ambiguous recovered message identity")
					}
					found = true
				}
			case chatstream.VerbPartStart:
				if active {
					kinds[ev.PartID] = ev.Kind
					if ev.Kind == string(chatstream.PartText) {
						order = append(order, ev.PartID)
					}
				}
			case chatstream.VerbPartDelta:
				if active && kinds[ev.PartID] == string(chatstream.PartText) {
					texts[ev.PartID] += ev.Text
				}
			case chatstream.VerbPartEnd:
				if active && kinds[ev.PartID] == string(chatstream.PartText) && len(ev.Final) > 0 {
					var f struct {
						Text *string `json:"text"`
					}
					if json.Unmarshal(ev.Final, &f) != nil || f.Text == nil {
						return "", errors.New("text final unavailable")
					}
					texts[ev.PartID] = *f.Text
				}
			case chatstream.VerbMessageEnd:
				if active {
					active = false
				}
			}
		}
		if !found {
			return "", errors.New("message text unavailable")
		}
		var text strings.Builder
		for _, part := range order {
			text.WriteString(texts[part])
		}
		return text.String(), nil
	}
}
