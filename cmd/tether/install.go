package main

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"

	"github.com/hollis-skunkworks/tether/internal/host"
)

// The operator supplies this immutable projection. Clients cannot choose
// commands, environment variables, secrets, grants or absolute directories.
type template struct {
	ID           string   `json:"id"`
	Name         string   `json:"name"`
	Summary      string   `json:"summary"`
	Instructions string   `json:"instructions,omitempty"`
	Skills       []string `json:"skills"`
	// MCP narrows the host default tool set to these server names; empty means all of it.
	MCP []string `json:"mcp,omitempty"`
}
type profile struct {
	Models []string `json:"models,omitempty"`
	ID     string   `json:"id"`
	Model  string   `json:"model"`
	Label  string   `json:"label"`
	// Adapter (default: the id) is the configured ACP adapter that runs the profile; Mode is the
	// ACP session mode it starts in (default per adapter). See profiles.go.
	Adapter string `json:"adapter,omitempty"`
	Mode    string `json:"mode,omitempty"`
}
type catalog struct {
	Installations []installation    `json:"installations,omitempty"`
	Revision      string            `json:"revision"`
	Templates     []template        `json:"templates"`
	Profiles      []profile         `json:"profiles"`
	Skills        map[string]string `json:"skill_text,omitempty"`
}
type installRequest struct {
	Action       string `json:"action,omitempty"`
	Model        string `json:"model,omitempty"`
	Version      string `json:"version,omitempty"`
	Confirm      bool   `json:"confirm,omitempty"`
	Revision     string `json:"revision"`
	Definition   string `json:"definition"`
	Profile      string `json:"profile"`
	Workspace    string `json:"workspace"`
	Name         string `json:"name"`
	Instructions string `json:"instructions,omitempty"`
}

var slug = regexp.MustCompile("^[a-z][a-z0-9-]{0,47}$")

func installer(cfg settings, h *host.Host) (http.Handler, error) {
	b, err := os.ReadFile(cfg.Catalog)
	if err != nil {
		return nil, err
	}
	var c catalog
	if err = json.Unmarshal(b, &c); err != nil {
		return nil, err
	}
	if c.Revision == "" || len(c.Profiles) == 0 {
		return nil, errors.New("invalid installation catalog")
	}
	roles := map[string]template{}
	choices := map[string]profile{}
	for i, t := range c.Templates {
		if !slug.MatchString(t.ID) || roles[t.ID].ID != "" || t.Instructions == "" {
			return nil, errors.New("invalid role")
		}
		for _, skill := range t.Skills {
			if !slug.MatchString(skill) || c.Skills[skill] == "" {
				return nil, errors.New("missing skill")
			}
		}
		roles[t.ID] = t
		c.Templates[i].Instructions = ""
	}
	for i, p := range c.Profiles {
		p, err = resolveProfile(p)
		if err != nil || len(cfg.Adapters[p.Adapter]) == 0 || p.Model == "" || choices[p.ID].ID != "" {
			return nil, errors.New("invalid runtime profile")
		}
		for _, m := range append(slices.Clone(p.Models), p.Model) {
			if !validModel(p, m) {
				return nil, errors.New("invalid model")
			}
		}
		choices[p.ID] = p
		c.Profiles[i] = p
	}
	skills := c.Skills
	c.Skills = nil
	defaults, err := loadDefaultMCP(cfg.DefaultMCP)
	if err != nil {
		return nil, err
	}
	if err = backfillMCP(cfg.BootRoot, defaults, roles); err != nil {
		return nil, err
	}
	var mu sync.Mutex
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		w.Header().Set("Content-Type", "application/json")
		mu.Lock()
		defer mu.Unlock()
		if r.Method == "GET" {
			result := c
			result.Installations = listInstallations(cfg.BootRoot)
			_ = json.NewEncoder(w).Encode(result)
			return
		}
		if r.Method != "POST" {
			w.WriteHeader(405)
			return
		}
		var in installRequest
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 24<<10))
		dec.DisallowUnknownFields()
		if dec.Decode(&in) != nil || dec.Decode(new(any)) != io.EOF {
			w.WriteHeader(400)
			return
		}
		if !slug.MatchString(in.Workspace) || in.Revision != c.Revision {
			w.WriteHeader(422)
			return
		}
		p, ok := choices[in.Profile]
		if in.Model != "" && in.Model != p.Model {
			if !slices.Contains(p.Models, in.Model) {
				w.WriteHeader(422)
				return
			}
			p.Model = in.Model
		}
		if in.Action != "" {
			editInstallation(w, r, cfg, h, in, p)
			return
		}
		t := roles[in.Definition]
		in.Name = strings.TrimSpace(in.Name)
		if !ok || in.Version != "" || in.Name == "" || utf8.RuneCountInString(in.Name) > 64 || strings.IndexFunc(in.Name, unicode.IsControl) >= 0 {
			w.WriteHeader(422)
			return
		}
		if in.Definition == "custom" {
			if strings.TrimSpace(in.Instructions) == "" || len(in.Instructions) > 4000 {
				w.WriteHeader(422)
				return
			}
			t = template{ID: "custom", Instructions: in.Instructions, Summary: "Custom assistant"}
		} else if t.ID == "" || in.Instructions != "" {
			w.WriteHeader(422)
			return
		}
		id := in.Workspace
		if !missing(filepath.Join(removedRoot(cfg.BootRoot), id)) {
			w.WriteHeader(409)
			return
		}
		dst := filepath.Join(cfg.BootRoot, id)
		if _, err := os.Lstat(dst); !os.IsNotExist(err) {
			w.WriteHeader(409)
			return
		}
		// Stage beside the boot root so a directory scan cannot see a partial installation.
		stage, err := os.MkdirTemp(filepath.Dir(cfg.BootRoot), ".agent-")
		if err != nil {
			w.WriteHeader(500)
			return
		}
		defer os.RemoveAll(stage)
		launch := newLaunch(id, in.Name, t.Summary, in.Revision, p)
		if defaults != nil {
			launch["mcp_config"] = seatMCPConfig
		}
		write := func(name string, data []byte) {
			if err != nil {
				return
			}
			path := filepath.Join(stage, name)
			if err = os.MkdirAll(filepath.Dir(path), 0700); err == nil {
				err = os.WriteFile(path, data, 0600)
			}
		}
		info, _ := json.Marshal(map[string]any{"definition": t.ID, "revision": in.Revision, "profile": p.ID, "adapter": p.Adapter, "mode": p.Mode, "skills": t.Skills})
		boot, _ := json.MarshalIndent(launch, "", "  ")
		write("AGENTS.md", []byte(t.Instructions))
		write("seat.lock", info)
		for _, s := range t.Skills {
			write(filepath.Join(".agents", "skills", s, "SKILL.md"), []byte(skills[s]))
		}
		write("launch.json", boot)
		if defaults != nil {
			write(seatMCPConfig, defaults.file(t.MCP))
		}
		if err != nil || os.Rename(stage, dst) != nil {
			w.WriteHeader(500)
			return
		}
		w.WriteHeader(201)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": id, "name": in.Name, "profile": p.ID, "revision": in.Revision})
	}), nil
}
