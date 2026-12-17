package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
)

func hostname() (string, error) { return os.Hostname() }

// The read-only catalog view for the presence surface (/presence/v1, scope tether.presence): the
// installations on this host and the install profiles, for fleet agents that only need to see them
// (S22). It reuses the installer's own GET, which already omits role bodies and skill text, and then
// narrows it again:
//
//   - installations drop `version` (the edit concurrency token; seeing it is harmless but a reader
//     has no use for it);
//   - profiles list id, label, model, models, adapter and mode;
//   - templates list id, name, summary and skill ids, never instructions.
//
// Only GET is served: every other method is 405. Nothing here can install, change, remove or restore.

type viewInstallation struct {
	Workspace string `json:"workspace"`
	Name      string `json:"name"`
	Profile   string `json:"profile"`
	Model     string `json:"model"`
	Removed   bool   `json:"removed"`
}

type viewProfile struct {
	ID      string   `json:"id"`
	Label   string   `json:"label,omitempty"`
	Model   string   `json:"model"`
	Models  []string `json:"models,omitempty"`
	Adapter string   `json:"adapter,omitempty"`
	Mode    string   `json:"mode,omitempty"`
}

type viewTemplate struct {
	ID      string   `json:"id"`
	Name    string   `json:"name,omitempty"`
	Summary string   `json:"summary,omitempty"`
	Skills  []string `json:"skills,omitempty"`
}

// catalogReadHandlers returns the GET handlers for /installations and /profiles. installed is the
// installer handler when an install catalog is configured (nil otherwise: installations are still
// listed from the boot root, with no profiles).
func catalogReadHandlers(cfg settings, installed http.Handler) (installations, profiles http.Handler) {
	load := func() (catalog, bool) {
		var c catalog
		if installed == nil {
			c.Installations = listInstallations(cfg.BootRoot)
			return c, false
		}
		rr := httptest.NewRecorder()
		installed.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/installations", nil))
		if rr.Code != 200 || json.Unmarshal(rr.Body.Bytes(), &c) != nil {
			return catalog{}, true
		}
		return c, true
	}
	serve := func(w http.ResponseWriter, r *http.Request, body func(c catalog, enabled bool) any) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", "GET")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		c, enabled := load()
		w.Header().Set("Cache-Control", "private, no-store")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(body(c, enabled))
	}
	installations = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serve(w, r, func(c catalog, enabled bool) any {
			rows := make([]viewInstallation, 0, len(c.Installations))
			for _, i := range c.Installations {
				rows = append(rows, viewInstallation{Workspace: i.Workspace, Name: i.Name, Profile: i.Profile, Model: i.Model, Removed: i.Removed})
			}
			hostName, _ := hostname()
			return map[string]any{"host": hostName, "catalog_enabled": enabled, "installations": rows}
		})
	})
	profiles = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serve(w, r, func(c catalog, enabled bool) any {
			ps := make([]viewProfile, 0, len(c.Profiles))
			for _, p := range c.Profiles {
				ps = append(ps, viewProfile{ID: p.ID, Label: p.Label, Model: p.Model, Models: p.Models, Adapter: p.Adapter, Mode: p.Mode})
			}
			ts := make([]viewTemplate, 0, len(c.Templates))
			for _, t := range c.Templates {
				ts = append(ts, viewTemplate{ID: t.ID, Name: t.Name, Summary: t.Summary, Skills: t.Skills})
			}
			hostName, _ := hostname()
			return map[string]any{"host": hostName, "catalog_enabled": enabled, "revision": c.Revision, "profiles": ps, "templates": ts}
		})
	})
	return installations, profiles
}
