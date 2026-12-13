package main

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"
)

// The operator supplies this immutable projection. Clients cannot choose
// commands, environment variables, secrets, grants or absolute directories.
type template struct {
	ID           string   `json:"id"`
	Name         string   `json:"name"`
	Summary      string   `json:"summary"`
	Instructions string   `json:"instructions,omitempty"`
	Skills       []string `json:"skills"`
}
type profile struct {
	ID    string `json:"id"`
	Model string `json:"model"`
	Label string `json:"label"`
}
type catalog struct {
	Revision  string            `json:"revision"`
	Templates []template        `json:"templates"`
	Profiles  []profile         `json:"profiles"`
	Skills    map[string]string `json:"skill_text,omitempty"`
}
type installRequest struct {
	Revision     string `json:"revision"`
	Definition   string `json:"definition"`
	Profile      string `json:"profile"`
	Workspace    string `json:"workspace"`
	Name         string `json:"name"`
	Instructions string `json:"instructions,omitempty"`
}

var slug = regexp.MustCompile("^[a-z][a-z0-9-]{0,47}$")

func installer(cfg settings) (http.Handler, error) {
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
	for _, p := range c.Profiles {
		if (p.ID != "local" && p.ID != "codex") || len(cfg.Adapters[p.ID]) == 0 || p.Model == "" || choices[p.ID].ID != "" {
			return nil, errors.New("invalid runtime profile")
		}
		choices[p.ID] = p
	}
	skills := c.Skills
	c.Skills = nil
	var mu sync.Mutex
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "private, no-store")
		w.Header().Set("Content-Type", "application/json")
		if r.Method == "GET" {
			_ = json.NewEncoder(w).Encode(c)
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
		p, ok := choices[in.Profile]
		t := roles[in.Definition]
		in.Name = strings.TrimSpace(in.Name)
		if !ok || !slug.MatchString(in.Workspace) || in.Name == "" || utf8.RuneCountInString(in.Name) > 64 || strings.IndexFunc(in.Name, unicode.IsControl) >= 0 || in.Revision != c.Revision {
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
		mu.Lock()
		defer mu.Unlock()
		id := in.Workspace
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
		launch := map[string]any{"schema": "seat-launch/0", "name": in.Name, "summary": t.Summary, "seat": id, "version": in.Revision,
			"shape": "continuity", "runtime": p.ID, "acp": map[string]any{"adapter": p.ID, "protocol": 1}, "strict_mcp": true, "require_resume": true, "lock": "seat.lock"}
		if p.ID == "local" {
			launch["env"] = map[string]string{"TETHER_MODEL": p.Model}
			launch["model"] = p.Model
		} else {
			launch["permission_mode"] = "read-only"
			launch["require_mode"] = true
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
		info, _ := json.Marshal(map[string]any{"definition": t.ID, "revision": in.Revision, "profile": p.ID, "skills": t.Skills})
		boot, _ := json.MarshalIndent(launch, "", "  ")
		write("AGENTS.md", []byte(t.Instructions))
		write("seat.lock", info)
		for _, s := range t.Skills {
			write(filepath.Join(".agents", "skills", s, "SKILL.md"), []byte(skills[s]))
		}
		write("launch.json", boot)
		if err != nil || os.Rename(stage, dst) != nil {
			w.WriteHeader(500)
			return
		}
		w.WriteHeader(201)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": id, "name": in.Name, "profile": p.ID, "revision": in.Revision})
	}), nil
}
