package host

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
	chatstream "github.com/hollis-labs/libs/ui/ui-go/chatstream"
	"github.com/hollis-skunkworks/seat-host/internal/acp"
)

type ToolGrant struct {
	Seat      string    `json:"seat"`
	Tool      string    `json:"tool"`
	CreatedAt time.Time `json:"created_at"`
}

type grantStore struct {
	mu    sync.Mutex
	path  string
	items []ToolGrant
}

func loadGrants(root string) (*grantStore, error) {
	g := &grantStore{path: filepath.Join(root, "data", "grants.json"), items: []ToolGrant{}}
	b, err := os.ReadFile(g.path)
	if errors.Is(err, os.ErrNotExist) {
		return g, nil
	}
	if err != nil {
		return nil, err
	}
	if err = json.Unmarshal(b, &g.items); err != nil {
		return nil, err
	}
	return g, nil
}

// Grant implements chat.Grants. The agent name is a session; grants belong to
// its seat, and only stable provider tool identities can be granted.
func (h *Host) Grant(_ context.Context, g chat.Grant) error {
	s := h.session(g.Agent)
	if s == nil {
		return chat.ErrNotFound
	}
	var d struct {
		Tool     string `json:"tool"`
		Standing bool   `json:"standing"`
	}
	if json.Unmarshal(g.Descriptor, &d) != nil || d.Tool == "" || !d.Standing {
		return chat.ErrScopeUnavailable
	}
	seat := s.record().Seat
	h.grants.mu.Lock()
	defer h.grants.mu.Unlock()
	for _, old := range h.grants.items {
		if old.Seat == seat && old.Tool == d.Tool {
			return nil
		}
	}
	next := append(append([]ToolGrant{}, h.grants.items...), ToolGrant{Seat: seat, Tool: d.Tool, CreatedAt: time.Now().UTC()})
	return h.grants.save(next)
}

func (g *grantStore) save(next []ToolGrant) error {
	b, err := json.MarshalIndent(next, "", "  ")
	if err != nil {
		return err
	}
	if err = os.WriteFile(g.path+".tmp", b, 0o600); err != nil {
		return err
	}
	if err = os.Rename(g.path+".tmp", g.path); err != nil {
		return err
	}
	g.items = next
	return nil
}

func (h *Host) ToolGrants() []ToolGrant {
	h.grants.mu.Lock()
	defer h.grants.mu.Unlock()
	items := append([]ToolGrant{}, h.grants.items...)
	sort.Slice(items, func(i, j int) bool {
		if items[i].Seat != items[j].Seat {
			return items[i].Seat < items[j].Seat
		}
		return items[i].Tool < items[j].Tool
	})
	return items
}

func (h *Host) RevokeToolGrant(seat, tool string) error {
	h.grants.mu.Lock()
	defer h.grants.mu.Unlock()
	next := []ToolGrant{}
	for _, g := range h.grants.items {
		if g.Seat != seat || g.Tool != tool {
			next = append(next, g)
		}
	}
	return h.grants.save(next)
}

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
	name, standing := t.permissionTool(ev.Descriptor)
	var d map[string]json.RawMessage
	if json.Unmarshal(ev.Descriptor, &d) != nil || d == nil {
		d = map[string]json.RawMessage{}
	}
	d["tool"], _ = json.Marshal(name)
	d["description"], _ = json.Marshal(ev.Reason)
	d["standing"], _ = json.Marshal(standing)
	ev.Descriptor, _ = json.Marshal(d)
	return ev
}

func (t *turn) answerGranted(m *acp.Message) bool {
	t.mu.Lock()
	name, ok := t.permissionTool(m.Params)
	t.mu.Unlock()
	if !ok {
		return false
	}
	g := t.s.h.grants
	seat := t.s.record().Seat
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, grant := range g.items {
		if grant.Seat == seat && grant.Tool == name {
			// Serialize selection with revocation. Each accepted call uses allow_once.
			return t.Answer(context.Background(), approvalKey(m.ID), chat.Decision{Allow: true, Scope: chat.ScopeOnce, Reason: "standing grant"}) == nil
		}
	}
	return false
}
