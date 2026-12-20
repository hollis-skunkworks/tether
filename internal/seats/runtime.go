package seats

import (
	"errors"
	"fmt"
	"maps"
	"slices"
)

// Runtime is one way a seat can run. launch.json's `runtime_choices` lists them, the default first. The
// seat's own env, env_files and mcp_config apply to every runtime; what belongs to one provider
// (its credential, its home directory) goes in that runtime, so it never reaches another provider.
type Runtime struct {
	ID             string            `json:"id"`
	Label          string            `json:"label,omitempty"`
	Adapter        string            `json:"adapter"`
	Model          string            `json:"model"`            // the default model
	Models         []string          `json:"models,omitempty"` // further models that may be chosen
	Effort         string            `json:"effort,omitempty"` // the default effort
	Efforts        []string          `json:"efforts,omitempty"`
	PermissionMode string            `json:"permission_mode,omitempty"`
	Env            map[string]string `json:"env,omitempty"`
	EnvFiles       map[string]string `json:"env_files,omitempty"`
}

// Choice is the runtime, model and effort a session runs with. An empty field is the default.
type Choice struct {
	Runtime string `json:"runtime"`
	Model   string `json:"model,omitempty"`
	Effort  string `json:"effort,omitempty"`
}

func (l Launch) checkRuntimes() error {
	seen := map[string]bool{}
	for _, r := range l.Runtimes {
		if r.ID == "" || r.Adapter == "" || r.Model == "" || seen[r.ID] {
			return errors.New("each of runtime_choices needs its own id, an adapter and a model")
		}
		seen[r.ID] = true
	}
	return nil
}

// Resolve fills a choice's defaults and refuses what the seat does not offer.
func (s Seat) Resolve(c Choice) (Choice, error) {
	if len(s.Runtimes) == 0 {
		return c, fmt.Errorf("seat %s offers no choice of runtime", s.Seat)
	}
	i := 0
	if c.Runtime != "" {
		if i = slices.IndexFunc(s.Runtimes, func(r Runtime) bool { return r.ID == c.Runtime }); i < 0 {
			return c, fmt.Errorf("seat %s has no runtime %q", s.Seat, c.Runtime)
		}
	}
	r := s.Runtimes[i]
	c.Runtime = r.ID
	if c.Model == "" {
		c.Model = r.Model
	}
	if c.Effort == "" {
		c.Effort = r.Effort
	}
	if c.Model != r.Model && !slices.Contains(r.Models, c.Model) {
		return c, fmt.Errorf("runtime %s has no model %q", r.ID, c.Model)
	}
	if c.Effort != r.Effort && !slices.Contains(r.Efforts, c.Effort) {
		return c, fmt.Errorf("runtime %s has no effort %q", r.ID, c.Effort)
	}
	return c, nil
}

// With is the seat as it runs with c. The model and effort are taken as recorded: a model dropped
// from the list since is for the agent to accept or refuse. A runtime the seat no longer has is an error.
func (s Seat) With(c Choice) Seat {
	i := slices.IndexFunc(s.Runtimes, func(r Runtime) bool { return r.ID == c.Runtime })
	if i < 0 {
		if s.Err == "" {
			s.Err = fmt.Sprintf("this session runs on %q, which the seat no longer offers", c.Runtime)
		}
		return s
	}
	r := s.Runtimes[i]
	s.Runtime, s.ACP.Adapter, s.ACP.Protocol = r.Adapter, r.Adapter, 1
	s.Model, s.Effort, s.PermissionMode = c.Model, c.Effort, r.PermissionMode
	s.Env, s.EnvFiles = merged(s.Env, r.Env), merged(s.EnvFiles, r.EnvFiles)
	return s
}

func merged(a, b map[string]string) map[string]string {
	out := map[string]string{}
	maps.Copy(out, a)
	maps.Copy(out, b)
	return out
}
