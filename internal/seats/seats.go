// Package seats discovers seats from rendered boot dirs: every directory under
// the boot root that holds a launch.json (schema seat-launch/0), as written by
// hollis-skunkworks/agent-system's render.
package seats

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// Shapes.
const (
	Continuity = "continuity"
	Concurrent = "concurrent"
)

// Launch is launch.json (seat-launch/0).
type Launch struct {
	RequireResume bool   `json:"require_resume"`
	RequireMode   bool   `json:"require_mode"`
	Schema        string `json:"schema"`
	Seat          string `json:"seat"`
	Name          string `json:"name"`
	Summary       string `json:"summary"`
	Version       string `json:"version"`
	Shape         string `json:"shape"`
	Kind          string `json:"kind,omitempty"` // lead, specialist, orchestrator, reviewer or worker, as rendered; "" when absent
	MaxSessions   int    `json:"max_sessions"`
	Runtime       string `json:"runtime"`
	ACP           struct {
		Adapter  string `json:"adapter"`
		Protocol int    `json:"protocol"`
	} `json:"acp"`
	Terminal *struct {
		Adapter string `json:"adapter"`
	} `json:"terminal,omitempty"`
	Env            map[string]string `json:"env"`
	EnvFiles       map[string]string `json:"env_files"`
	MCPConfig      string            `json:"mcp_config"`
	StrictMCP      bool              `json:"strict_mcp"`
	Model          string            `json:"model"`
	Effort         string            `json:"effort"`
	PermissionMode string            `json:"permission_mode"`
	HomeSettings   string            `json:"home_settings"`
	Continuity     struct {
		Progress string `json:"progress"`
		Worklist string `json:"worklist"`
	} `json:"continuity"`
	Lock string `json:"lock"`
	// Runtimes are the providers and models a session of this seat can be opened with, the default
	// first (runtime.go). They replace runtime, acp, model, effort and permission_mode above. The key
	// is not `runtimes`: Agent System seats already carry an object of that name, which is not ours.
	Runtimes []Runtime `json:"runtime_choices,omitempty"`
	// SurfaceTools are Surface tools this seat gets beyond the defaults every chat seat has
	// (cards and cite): tool names or path.Match globs, e.g. "notes_*".
	SurfaceTools []string `json:"surface_tools"`
}

// Seat is one discovered seat.
type Seat struct {
	Launch
	Dir string `json:"dir"`
	// Lock is seat.lock as written by the render, verbatim.
	LockJSON json.RawMessage `json:"-"`
	// Err is set when the boot dir is present but unusable.
	Err string `json:"error,omitempty"`
}

// MCPServer is one entry of ACP session/new mcpServers: stdio (Command, Args, Env), or http /
// sse (Type, URL, Headers), which ACP agents advertise in mcpCapabilities.
type MCPServer struct {
	Name    string   `json:"name"`
	Command string   `json:"command"`
	Args    []string `json:"args"`
	Env     []EnvVar `json:"env"`

	Type    string   `json:"-"`
	URL     string   `json:"-"`
	Headers []EnvVar `json:"-"`
}

// MarshalJSON writes the ACP shape for the server's transport.
func (m MCPServer) MarshalJSON() ([]byte, error) {
	if m.Type == "http" || m.Type == "sse" {
		h := m.Headers
		if h == nil {
			h = []EnvVar{}
		}
		return json.Marshal(struct {
			Type    string   `json:"type"`
			Name    string   `json:"name"`
			URL     string   `json:"url"`
			Headers []EnvVar `json:"headers"`
		}{m.Type, m.Name, m.URL, h})
	}
	type stdio MCPServer
	return json.Marshal(stdio(m))
}

// EnvVar is an ACP env entry.
type EnvVar struct {
	Name  string `json:"name"`
	Value string `json:"value"`
}

// Scan reads every boot dir under root.
func Scan(root string) ([]Seat, error) {
	ents, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	var out []Seat
	for _, e := range ents {
		if !e.IsDir() {
			continue
		}
		dir := filepath.Join(root, e.Name())
		if _, err := os.Stat(filepath.Join(dir, "launch.json")); err != nil {
			continue
		}
		out = append(out, Load(dir))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Seat < out[j].Seat })
	return out, nil
}

// Load reads one boot dir. Problems are reported in Seat.Err, not as an error.
func Load(dir string) Seat {
	s := Seat{Dir: dir}
	b, err := os.ReadFile(filepath.Join(dir, "launch.json"))
	if err != nil {
		s.Seat, s.Err = filepath.Base(dir), err.Error()
		return s
	}
	if err := json.Unmarshal(b, &s.Launch); err != nil {
		s.Seat, s.Err = filepath.Base(dir), "launch.json: "+err.Error()
		return s
	}
	if s.Seat == "" {
		s.Seat = filepath.Base(dir)
	}
	if s.Name == "" {
		s.Name = s.Seat
	}
	switch {
	case !strings.HasPrefix(s.Schema, "seat-launch/"):
		s.Err = "unknown schema " + s.Schema
	case s.Shape != Continuity && s.Shape != Concurrent:
		s.Err = "unknown shape " + s.Shape
	case s.Terminal != nil && (s.Terminal.Adapter == "" || s.ACP.Adapter != ""):
		s.Err = "terminal needs an adapter and cannot also select an ACP adapter"
	case s.Terminal != nil && len(s.Runtimes) > 0:
		s.Err = "a terminal seat cannot list runtimes"
	default:
		if err := s.checkRuntimes(); err != nil {
			s.Err = err.Error()
		}
	}
	if s.Shape == Continuity || s.MaxSessions < 1 {
		if s.Shape == Continuity {
			s.MaxSessions = 1
		} else {
			s.MaxSessions = 4
		}
	}
	if s.Lock != "" {
		if lb, err := os.ReadFile(filepath.Join(dir, s.Lock)); err == nil && json.Valid(lb) {
			s.LockJSON = lb
		}
	}
	return s
}

// Environ is the agent's environment: base, then launch env, then env_files
// (each file's trimmed contents).
func (s Seat) Environ(base []string) ([]string, error) {
	env := append([]string(nil), base...)
	keys := make([]string, 0, len(s.Env))
	for k := range s.Env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		env = append(env, k+"="+s.Env[k])
	}
	for k, f := range s.EnvFiles {
		b, err := os.ReadFile(f)
		if err != nil {
			return nil, fmt.Errorf("env_files %s: %w", k, err)
		}
		env = append(env, k+"="+strings.TrimSpace(string(b)))
	}
	return env, nil
}

// MCPServers reads the seat's MCP config (Claude .mcp.json shape) into ACP
// mcpServers. Only stdio servers are supported.
func (s Seat) MCPServers() ([]MCPServer, error) {
	out := []MCPServer{}
	if s.MCPConfig == "" {
		return out, nil
	}
	b, err := os.ReadFile(filepath.Join(s.Dir, s.MCPConfig))
	if err != nil {
		return nil, err
	}
	var cfg struct {
		MCPServers map[string]struct {
			Type    string            `json:"type"`
			Command string            `json:"command"`
			Args    []string          `json:"args"`
			Env     map[string]string `json:"env"`
			URL     string            `json:"url"`
			Headers map[string]string `json:"headers"`
		} `json:"mcpServers"`
	}
	if err := json.Unmarshal(b, &cfg); err != nil {
		return nil, fmt.Errorf("%s: %w", s.MCPConfig, err)
	}
	names := make([]string, 0, len(cfg.MCPServers))
	for n := range cfg.MCPServers {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		v := cfg.MCPServers[n]
		if v.Type == "http" || v.Type == "sse" {
			if v.URL == "" {
				return nil, fmt.Errorf("%s: server %s: type %q needs a url", s.MCPConfig, n, v.Type)
			}
			srv := MCPServer{Name: n, Type: v.Type, URL: v.URL, Headers: []EnvVar{}}
			hk := make([]string, 0, len(v.Headers))
			for k := range v.Headers {
				hk = append(hk, k)
			}
			sort.Strings(hk)
			for _, k := range hk {
				srv.Headers = append(srv.Headers, EnvVar{Name: k, Value: v.Headers[k]})
			}
			out = append(out, srv)
			continue
		}
		if v.Type != "" && v.Type != "stdio" {
			return nil, fmt.Errorf("%s: server %s: type %q not supported", s.MCPConfig, n, v.Type)
		}
		srv := MCPServer{Name: n, Command: v.Command, Args: v.Args, Env: []EnvVar{}}
		if srv.Args == nil {
			srv.Args = []string{}
		}
		for k, val := range v.Env {
			srv.Env = append(srv.Env, EnvVar{Name: k, Value: val})
		}
		out = append(out, srv)
	}
	return out, nil
}
