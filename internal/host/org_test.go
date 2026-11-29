package host

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// writeKindSeat is writeSeat with a kind in launch.json ("" leaves it out).
func writeKindSeat(t *testing.T, boot, id, kind string) {
	t.Helper()
	writeSeat(t, boot, id, "concurrent")
	if kind == "" {
		return
	}
	p := filepath.Join(boot, id, "launch.json")
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	m["kind"] = kind
	b, _ = json.Marshal(m)
	if err := os.WriteFile(p, b, 0o644); err != nil {
		t.Fatal(err)
	}
}

type orgEnv struct {
	t          *testing.T
	boot, root string
	h          *Host
	srv        *httptest.Server
}

func newOrgEnv(t *testing.T) *orgEnv {
	t.Helper()
	e := &orgEnv{t: t, boot: t.TempDir(), root: t.TempDir()}
	writeKindSeat(t, e.boot, "lead-seat", "lead")
	writeKindSeat(t, e.boot, "orch", "orchestrator")
	writeKindSeat(t, e.boot, "worker-a", "worker")
	writeKindSeat(t, e.boot, "plain", "")
	e.start()
	return e
}

// start runs a host and its handler on the env's boot and data dirs.
func (e *orgEnv) start() {
	e.t.Helper()
	h, err := New(Config{BootRoot: e.boot, Root: e.root, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Adapters: map[string][]string{"claude": {os.Args[0], "-test.run=^$"}}})
	if err != nil {
		e.t.Fatal(err)
	}
	e.h = h
	e.srv = httptest.NewServer(h.Handler(http.NotFoundHandler(), "host-token"))
	e.t.Cleanup(e.stop)
}

func (e *orgEnv) stop() {
	if e.srv != nil {
		e.srv.Close()
		e.h.Shutdown()
		e.srv = nil
	}
}

// do sends a request with the token and decodes a JSON answer into out (when not nil).
func (e *orgEnv) do(method, path, body string, out any) int {
	e.t.Helper()
	return e.doAuth(method, path, body, "Bearer host-token", out)
}

func (e *orgEnv) doAuth(method, path, body, auth string, out any) int {
	e.t.Helper()
	req, _ := http.NewRequest(method, e.srv.URL+path, strings.NewReader(body))
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	b, _ := io.ReadAll(res.Body)
	if out != nil && len(b) > 0 {
		if err := json.Unmarshal(b, out); err != nil {
			e.t.Fatalf("%s %s: %d %s: %v", method, path, res.StatusCode, b, err)
		}
	}
	return res.StatusCode
}

// Acceptance 1: GET /seats carries the kind of every seat whose launch file has one, and no
// kind field for a seat without one.
func TestSeatsCarryKind(t *testing.T) {
	e := newOrgEnv(t)
	var got struct {
		Seats []map[string]any `json:"seats"`
	}
	if code := e.do("GET", "/seats", "", &got); code != 200 {
		t.Fatalf("GET /seats: %d", code)
	}
	kinds := map[string]any{}
	for _, s := range got.Seats {
		k, ok := s["kind"]
		if !ok {
			k = "<none>"
		}
		kinds[s["seat"].(string)] = k
		if s["shape"] != "concurrent" || s["sessions"] == nil {
			t.Fatalf("seat view lost its fields: %v", s)
		}
	}
	want := map[string]any{"lead-seat": "lead", "orch": "orchestrator", "worker-a": "worker", "plain": "<none>"}
	if !reflect.DeepEqual(kinds, want) {
		t.Fatalf("kinds %v, want %v", kinds, want)
	}
}

type cellJSON struct {
	ID      string   `json:"id"`
	Name    string   `json:"name"`
	Lead    *string  `json:"lead"`
	Members []string `json:"members"`
}
type divisionJSON struct {
	ID      string     `json:"id"`
	Name    string     `json:"name"`
	Members []string   `json:"members"`
	Cells   []cellJSON `json:"cells"`
}
type agencyJSON struct {
	ID        string         `json:"id"`
	Name      string         `json:"name"`
	Divisions []divisionJSON `json:"divisions"`
}
type agenciesJSON struct {
	Agencies []agencyJSON `json:"agencies"`
}

// build is acceptance 2's structure: agency > division > cell with three seats, one the lead,
// and one seat directly in the division. An unknown (in-app) id is kept as given.
func (e *orgEnv) build() (agencyJSON, divisionJSON, cellJSON) {
	e.t.Helper()
	var a agencyJSON
	var d divisionJSON
	var c cellJSON
	if code := e.do("POST", "/agencies", `{"name":"Hollis Labs"}`, &a); code != 201 || a.ID == "" || a.Name != "Hollis Labs" || a.Divisions == nil {
		e.t.Fatalf("POST /agencies: %d %+v", code, a)
	}
	if code := e.do("POST", "/agencies/"+a.ID+"/divisions", `{"name":"Engineering"}`, &d); code != 201 || d.ID == "" || d.Members == nil || d.Cells == nil {
		e.t.Fatalf("POST divisions: %d %+v", code, d)
	}
	if code := e.do("POST", "/divisions/"+d.ID+"/cells", `{"name":"Seat host"}`, &c); code != 201 || c.ID == "" || c.Lead != nil || c.Members == nil {
		e.t.Fatalf("POST cells: %d %+v", code, c)
	}
	if code := e.do("PATCH", "/cells/"+c.ID, `{"members":["lead-seat","worker-a","app:in-app-seat"],"lead":"lead-seat"}`, &c); code != 200 {
		e.t.Fatalf("PATCH cell: %d %+v", code, c)
	}
	if code := e.do("PATCH", "/divisions/"+d.ID, `{"members":["orch"]}`, &d); code != 200 {
		e.t.Fatalf("PATCH division: %d %+v", code, d)
	}
	return a, d, c
}

// Acceptance 2: GET /agencies returns exactly what was built.
func TestAgenciesBuildAndRead(t *testing.T) {
	e := newOrgEnv(t)
	a, d, c := e.build()
	var raw map[string]any
	if code := e.do("GET", "/agencies", "", &raw); code != 200 {
		t.Fatalf("GET /agencies: %d", code)
	}
	want := map[string]any{"agencies": []any{map[string]any{
		"id": a.ID, "name": "Hollis Labs", "divisions": []any{map[string]any{
			"id": d.ID, "name": "Engineering", "members": []any{"orch"}, "cells": []any{map[string]any{
				"id": c.ID, "name": "Seat host", "lead": "lead-seat", "members": []any{"lead-seat", "worker-a", "app:in-app-seat"},
			}},
		}},
	}}}
	if !reflect.DeepEqual(raw, want) {
		gb, _ := json.Marshal(raw)
		wb, _ := json.Marshal(want)
		t.Fatalf("GET /agencies\n got %s\nwant %s", gb, wb)
	}
}

// Acceptance 3: removing the lead from the members clears the lead; deleting the division
// removes its cell and leaves the seats as they were.
func TestLeadClearsAndDivisionDeleteCascades(t *testing.T) {
	e := newOrgEnv(t)
	a, d, c := e.build()
	var seatsBefore, seatsAfter map[string]any
	e.do("GET", "/seats", "", &seatsBefore)

	var cleared cellJSON
	if code := e.do("PATCH", "/cells/"+c.ID, `{"members":["worker-a","app:in-app-seat"]}`, &cleared); code != 200 || cleared.Lead != nil || len(cleared.Members) != 2 {
		t.Fatalf("lead after removal: %d %+v", code, cleared)
	}
	var raw map[string]any
	e.do("GET", "/agencies", "", &raw)
	cell := raw["agencies"].([]any)[0].(map[string]any)["divisions"].([]any)[0].(map[string]any)["cells"].([]any)[0].(map[string]any)
	if _, ok := cell["lead"]; ok {
		t.Fatalf("lead still in GET /agencies: %v", cell)
	}

	if code := e.do("DELETE", "/divisions/"+d.ID, "", nil); code != 204 {
		t.Fatalf("DELETE division: %d", code)
	}
	var got agenciesJSON
	e.do("GET", "/agencies", "", &got)
	if len(got.Agencies) != 1 || got.Agencies[0].ID != a.ID || len(got.Agencies[0].Divisions) != 0 {
		t.Fatalf("after DELETE division: %+v", got)
	}
	var errBody map[string]any
	if code := e.do("PATCH", "/cells/"+c.ID, `{"name":"x"}`, &errBody); code != 404 || errBody["code"] != "not_found" {
		t.Fatalf("cell of a deleted division: %d %v", code, errBody)
	}
	e.do("GET", "/seats", "", &seatsAfter)
	if !reflect.DeepEqual(seatsBefore, seatsAfter) {
		t.Fatalf("seats changed\nbefore %v\nafter  %v", seatsBefore, seatsAfter)
	}
	for _, s := range []string{"lead-seat", "orch", "worker-a"} {
		if _, err := os.Stat(filepath.Join(e.boot, s, "launch.json")); err != nil {
			t.Fatalf("seat %s touched: %v", s, err)
		}
	}

	// Deleting the agency takes its divisions with it.
	var d2 divisionJSON
	e.do("POST", "/agencies/"+a.ID+"/divisions", `{"name":"Second"}`, &d2)
	if code := e.do("DELETE", "/agencies/"+a.ID, "", nil); code != 204 {
		t.Fatalf("DELETE agency: %d", code)
	}
	if code := e.do("PATCH", "/divisions/"+d2.ID, `{"name":"x"}`, nil); code != 404 {
		t.Fatalf("division of a deleted agency: %d", code)
	}
}

// Acceptance 4: the structure outlives a restart of the host on the same data dir.
func TestAgenciesPersistAcrossRestart(t *testing.T) {
	e := newOrgEnv(t)
	e.build()
	var before, after map[string]any
	e.do("GET", "/agencies", "", &before)
	e.stop()
	if _, err := os.Stat(filepath.Join(e.root, "data", "org.json")); err != nil {
		t.Fatalf("org.json: %v", err)
	}
	e.start()
	e.do("GET", "/agencies", "", &after)
	if !reflect.DeepEqual(before, after) || len(after["agencies"].([]any)) != 1 {
		t.Fatalf("after restart\n got %v\nwant %v", after, before)
	}
}

// Acceptance 5: without the bearer token every structure route is refused like the others.
func TestAgenciesNeedToken(t *testing.T) {
	e := newOrgEnv(t)
	a, d, c := e.build()
	for _, r := range [][2]string{
		{"GET", "/agencies"}, {"POST", "/agencies"}, {"PATCH", "/agencies/" + a.ID}, {"DELETE", "/agencies/" + a.ID},
		{"POST", "/agencies/" + a.ID + "/divisions"}, {"PATCH", "/divisions/" + d.ID}, {"DELETE", "/divisions/" + d.ID},
		{"POST", "/divisions/" + d.ID + "/cells"}, {"PATCH", "/cells/" + c.ID}, {"DELETE", "/cells/" + c.ID},
		{"GET", "/seats"},
	} {
		for _, auth := range []string{"", "Bearer wrong"} {
			var body map[string]any
			if code := e.doAuth(r[0], r[1], `{"name":"x"}`, auth, &body); code != 401 || body["code"] != "unauthorized" {
				t.Fatalf("%s %s auth %q: %d %v", r[0], r[1], auth, code, body)
			}
		}
	}
	var got agenciesJSON
	e.do("GET", "/agencies", "", &got)
	if len(got.Agencies) != 1 || got.Agencies[0].Name != "Hollis Labs" || len(got.Agencies[0].Divisions[0].Cells) != 1 {
		t.Fatalf("refused requests changed the structure: %+v", got)
	}
}

// The 4xx answers the Surface side matches on.
func TestAgenciesErrors(t *testing.T) {
	e := newOrgEnv(t)
	a, d, c := e.build()
	for _, tc := range []struct {
		method, path, body string
		status             int
		code               string
	}{
		{"POST", "/agencies", `{}`, 400, "invalid_request"},
		{"POST", "/agencies", `{"name":"  "}`, 400, "invalid_request"},
		{"POST", "/agencies", `not json`, 400, "invalid_request"},
		{"POST", "/agencies", ``, 400, "invalid_request"},
		{"POST", "/agencies", `{"name":"` + strings.Repeat("x", 201) + `"}`, 400, "invalid_request"},
		{"PATCH", "/agencies/" + a.ID, `{}`, 400, "invalid_request"},
		{"PATCH", "/agencies/nope", `{"name":"x"}`, 404, "not_found"},
		{"DELETE", "/agencies/nope", ``, 404, "not_found"},
		{"POST", "/agencies/nope/divisions", `{"name":"x"}`, 404, "not_found"},
		{"POST", "/agencies/" + a.ID + "/divisions", `{"name":""}`, 400, "invalid_request"},
		{"PATCH", "/divisions/" + d.ID, `{}`, 400, "invalid_request"},
		{"PATCH", "/divisions/" + d.ID, `{"members":"orch"}`, 400, "invalid_request"},
		{"PATCH", "/divisions/" + d.ID, `{"members":[""]}`, 400, "invalid_request"},
		{"PATCH", "/divisions/nope", `{"name":"x"}`, 404, "not_found"},
		{"DELETE", "/divisions/nope", ``, 404, "not_found"},
		{"POST", "/divisions/nope/cells", `{"name":"x"}`, 404, "not_found"},
		{"PATCH", "/cells/" + c.ID, `{"lead":"orch"}`, 400, "lead_not_member"},
		{"PATCH", "/cells/" + c.ID, `{"members":["orch"],"lead":"lead-seat"}`, 400, "lead_not_member"},
		{"PATCH", "/cells/" + c.ID, `{"lead":7}`, 400, "invalid_request"},
		{"PATCH", "/cells/" + c.ID, `{}`, 400, "invalid_request"},
		{"PATCH", "/cells/nope", `{"name":"x"}`, 404, "not_found"},
		{"DELETE", "/cells/nope", ``, 404, "not_found"},
	} {
		var body map[string]any
		code := e.do(tc.method, tc.path, tc.body, &body)
		if code != tc.status || body["code"] != tc.code || body["message"] == "" {
			t.Errorf("%s %s %s: %d %v, want %d %s", tc.method, tc.path, tc.body, code, body, tc.status, tc.code)
		}
	}
	// None of the refused changes landed.
	var got agenciesJSON
	e.do("GET", "/agencies", "", &got)
	cell := got.Agencies[0].Divisions[0].Cells[0]
	if len(got.Agencies) != 1 || cell.Lead == nil || *cell.Lead != "lead-seat" || len(cell.Members) != 3 {
		t.Fatalf("after refused changes: %+v", got)
	}
	// An empty lead clears it; PATCH agency renames.
	var c2 cellJSON
	if code := e.do("PATCH", "/cells/"+c.ID, `{"lead":""}`, &c2); code != 200 || c2.Lead != nil || len(c2.Members) != 3 {
		t.Fatalf("empty lead: %d %+v", code, c2)
	}
	var a2 agencyJSON
	if code := e.do("PATCH", "/agencies/"+a.ID, `{"name":"Personal"}`, &a2); code != 200 || a2.Name != "Personal" || len(a2.Divisions) != 1 {
		t.Fatalf("rename: %d %+v", code, a2)
	}
}

// An unreadable org.json is left alone and the routes say so; the rest of the host works.
func TestAgenciesUnreadableFile(t *testing.T) {
	boot, root := t.TempDir(), t.TempDir()
	writeKindSeat(t, boot, "orch", "orchestrator")
	if err := os.MkdirAll(filepath.Join(root, "data"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "data", "org.json"), []byte("{broken"), 0o600); err != nil {
		t.Fatal(err)
	}
	e := &orgEnv{t: t, boot: boot, root: root}
	e.start()
	var body map[string]any
	if code := e.do("POST", "/agencies", `{"name":"x"}`, &body); code != 500 || body["code"] != "org_unavailable" {
		t.Fatalf("POST with a broken file: %d %v", code, body)
	}
	if code := e.do("GET", "/seats", "", nil); code != 200 {
		t.Fatalf("GET /seats: %d", code)
	}
	if b, _ := os.ReadFile(filepath.Join(root, "data", "org.json")); string(b) != "{broken" {
		t.Fatalf("broken file overwritten: %s", b)
	}
}
