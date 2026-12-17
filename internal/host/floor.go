package host

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"

	chat "github.com/hollis-labs/libs/agent/chat"

	"github.com/hollis-skunkworks/tether/internal/acp"
)

// Approval modes for Config.Approvals.
const (
	// ApprovalsAllow answers session/request_permission with allow (logged, and kept in the run's
	// telemetry as "auto-allow") except for the hard floor. Unattended sessions are the default;
	// the approvals queue is opt-in: a session with rec.Ask, or a seat in Config.AskSeats.
	ApprovalsAllow = "allow"
	// ApprovalsAsk sends every request the floor does not refuse to the approvals queue. The empty
	// value (a library caller that sets nothing) behaves the same.
	ApprovalsAsk = "ask"
)

// FloorRule is one command pattern on the floor. WriteOnly rules guard a place that may be read
// but not destroyed (backups, releases): the command must also match floorWrite to be refused.
type FloorRule struct {
	Pattern   string `json:"pattern"`
	WriteOnly bool   `json:"write_only,omitempty"`
}

// FloorConfig tunes the hard floor. The built-in list (defaultFloor*) stays unless NoDefaults is
// set; Commands and Tools add to it. The floor is applied in every approval mode and to every
// session, ask-gated ones included.
type FloorConfig struct {
	Commands   []FloorRule `json:"commands,omitempty"`
	Tools      []string    `json:"tools,omitempty"` // tool names, any MCP server prefix stripped
	NoDefaults bool        `json:"no_defaults,omitempty"`
}

// Seat Host's floor, ported (hollis-skunkworks/seat-host internal/host/autoallow.go): destructive
// filesystem and disk commands, piping a download into a shell, writes to backups and fleet
// releases, force/main/mirror git pushes, repository and release deletion, dropping a database.
var defaultFloorCommands = []FloorRule{
	{Pattern: `\brm\s+(-[a-zA-Z]*\s+)*-[a-zA-Z]*[rR][a-zA-Z]*\s+(-[a-zA-Z]+\s+)*(/|/\*|~|~/|\$HOME/?)(\s|$|;|&|\|)`},
	{Pattern: `\brm\s+(-[a-zA-Z]+\s+)*--no-preserve-root\b`},
	{Pattern: `\bmkfs(\.[a-z0-9]+)?\b`},
	{Pattern: `\bdd\b[^|;&]*\bof=/dev/`},
	{Pattern: `\b(curl|wget)\b[^|;&]*\|\s*(sudo\s+)?(ba|z|da|k)?sh\b`},
	{Pattern: `/srv/data/backups`, WriteOnly: true},
	{Pattern: `\.local/share/fleet/releases`, WriteOnly: true},
	{Pattern: `\bgit\s+push\b[^;&|]*(\s--force\b|\s-f\b|\s--force-with-lease\b|\s--mirror\b|\s\+[^\s]+)`},
	{Pattern: `\bgit\s+push\b[^;&|]*\s(origin\s+)?(HEAD:)?(refs/heads/)?(main|master|release)(\s|$)`},
	{Pattern: `\bgh\s+repo\s+delete\b`},
	{Pattern: `\bgh\s+release\s+delete\b`},
	{Pattern: `(?i)\bdrop\s+(database|schema)\b`},
}

var defaultFloorTools = []string{"registry_record_delete", "registry_retention_run", "workspace_delete", "tesseract_workspace_delete"}

// floorWrite: a path guarded write-only is readable; deleting, moving over or truncating it is not.
var floorWrite = regexp.MustCompile(`\b(rm|mv|shred|truncate|unlink|rsync\b[^;&|]*--delete)\b|>\s*\S*(/srv/data/backups|fleet/releases)`)

type floorRule struct {
	re        *regexp.Regexp
	writeOnly bool
}

// floor is a compiled FloorConfig.
type floor struct {
	rules []floorRule
	tools map[string]bool
}

func newFloor(c FloorConfig) (*floor, error) {
	f := &floor{tools: map[string]bool{}}
	var rules []FloorRule
	tools := c.Tools
	if !c.NoDefaults {
		rules = append(rules, defaultFloorCommands...)
		tools = append(append([]string{}, defaultFloorTools...), tools...)
	}
	rules = append(rules, c.Commands...)
	for _, r := range rules {
		re, err := regexp.Compile(r.Pattern)
		if err != nil || strings.TrimSpace(r.Pattern) == "" {
			return nil, fmt.Errorf("floor: bad command pattern %q: %v", r.Pattern, err)
		}
		f.rules = append(f.rules, floorRule{re: re, writeOnly: r.WriteOnly})
	}
	for _, t := range tools {
		if t = strings.TrimSpace(t); t != "" {
			f.tools[t] = true
		}
	}
	return f, nil
}

// reason reports why a permission request hits the floor, or "".
func (f *floor) reason(tool, command string) string {
	base := tool
	if i := strings.LastIndex(base, "__"); i >= 0 {
		base = base[i+2:]
	}
	if f.tools[base] {
		return "hard floor: tool " + base
	}
	if command == "" {
		return ""
	}
	for _, r := range f.rules {
		if !r.re.MatchString(command) || (r.writeOnly && !floorWrite.MatchString(command)) {
			continue
		}
		return "hard floor: command matches " + r.re.String()
	}
	return ""
}

// permissionCommand pulls the command text out of a request's rawInput, when the adapter sends one:
// a string (Claude Bash) or an argv array (Codex).
func permissionCommand(params json.RawMessage) string {
	var p struct {
		ToolCall struct {
			RawInput json.RawMessage `json:"rawInput"`
		} `json:"toolCall"`
	}
	if json.Unmarshal(params, &p) != nil {
		return ""
	}
	var in map[string]json.RawMessage
	if json.Unmarshal(p.ToolCall.RawInput, &in) == nil {
		for _, k := range []string{"command", "cmd", "script"} {
			raw, ok := in[k]
			if !ok {
				continue
			}
			var s string
			if json.Unmarshal(raw, &s) == nil {
				return s
			}
			var argv []string
			if json.Unmarshal(raw, &argv) == nil {
				return strings.Join(argv, " ")
			}
		}
	}
	return ""
}

// askGated reports whether this session's permission requests go to the approvals queue.
func (s *session) askGated() bool {
	if s.h.cfg.Approvals != ApprovalsAllow { // empty (library default) keeps the queue
		return true
	}
	rec := s.record()
	if rec.Ask {
		return true
	}
	for _, seat := range s.h.cfg.AskSeats {
		if seat == rec.Seat {
			return true
		}
	}
	return false
}

// answerHardFloor refuses a request on the hard floor, whatever the mode. The decision is logged
// and kept in the run's telemetry (the approval's decision is the reason).
func (t *turn) answerHardFloor(m *acp.Message) bool {
	t.mu.Lock()
	name, _ := t.permissionTool(m.Params)
	t.mu.Unlock()
	cmd := permissionCommand(m.Params)
	reason := t.s.h.floor.reason(name, cmd)
	if reason == "" {
		return false
	}
	rec := t.s.record()
	t.s.h.log.Warn("permission denied (hard floor)", "seat", rec.Seat, "session", rec.ID, "run", t.runID, "tool", name, "command", truncate(cmd, 300), "reason", reason)
	return t.Answer(context.Background(), approvalKey(m.ID), chat.Decision{Allow: false, Reason: reason}) == nil
}

// answerAutoAllow allows a request when the session is not ask-gated, and logs it. The run's
// telemetry keeps it as an approval decided "auto-allow".
func (t *turn) answerAutoAllow(m *acp.Message) bool {
	if t.s.askGated() {
		return false
	}
	t.mu.Lock()
	name, _ := t.permissionTool(m.Params)
	t.mu.Unlock()
	rec := t.s.record()
	t.s.h.log.Info("permission auto-allowed", "seat", rec.Seat, "session", rec.ID, "run", t.runID, "tool", name, "command", truncate(permissionCommand(m.Params), 300))
	return t.Answer(context.Background(), approvalKey(m.ID), chat.Decision{Allow: true, Scope: chat.ScopeOnce, Reason: "auto-allow"}) == nil
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}
