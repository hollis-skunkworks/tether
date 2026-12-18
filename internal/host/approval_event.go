package host

import (
	"encoding/json"

	chatstream "github.com/hollis-labs/libs/ui/ui-go/chatstream"
)

// permissionTool requires allow_once so native adapter caching cannot bypass a
// later revocation. Never infer a tool identity from a display title.
func (t *turn) permissionTool(params json.RawMessage) (string, bool) {
	var p struct {
		ToolCall struct {
			ID   string `json:"toolCallId"`
			Meta struct {
				ClaudeCode struct {
					ToolName string `json:"toolName"`
				} `json:"claudeCode"`
			} `json:"_meta"`
		} `json:"toolCall"`
		Options []struct {
			Kind string `json:"kind"`
		} `json:"options"`
	}
	if json.Unmarshal(params, &p) != nil {
		return "", false
	}
	name := p.ToolCall.Meta.ClaudeCode.ToolName
	if name == "" {
		if tool := t.tools[p.ToolCall.ID]; tool != nil {
			name = tool.Name
		}
	}
	once := false
	for _, o := range p.Options {
		if o.Kind == "allow_once" {
			once = true
		}
	}
	return name, name != "" && once
}

func (t *turn) approvalDescriptor(ev chatstream.Event) chatstream.Event {
	name, _ := t.permissionTool(ev.Descriptor)
	var d map[string]json.RawMessage
	if json.Unmarshal(ev.Descriptor, &d) != nil || d == nil {
		d = map[string]json.RawMessage{}
	}
	d["tool"], _ = json.Marshal(name)
	d["description"], _ = json.Marshal(ev.Reason)
	d["standing"], _ = json.Marshal(false)
	ev.Descriptor, _ = json.Marshal(d)
	return ev
}
