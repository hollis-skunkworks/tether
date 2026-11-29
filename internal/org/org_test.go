package org

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func open(t *testing.T, path string) *Store {
	t.Helper()
	s, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func ptr[T any](v T) *T { return &v }

func TestEmptyStoreHasArraysAndNoFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data", "org.json")
	s := open(t, path)
	b, _ := json.Marshal(map[string]any{"agencies": s.Agencies()})
	if string(b) != `{"agencies":[]}` {
		t.Fatalf("got %s", b)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("file written before any change: %v", err)
	}
}

func TestBuildAndRules(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "org.json")
	s := open(t, path)
	a, err := s.CreateAgency("  Hollis Labs ")
	if err != nil || a.Name != "Hollis Labs" || !strings.HasPrefix(a.ID, "agy_") || a.Divisions == nil {
		t.Fatalf("agency %+v %v", a, err)
	}
	d, err := s.CreateDivision(a.ID, "Engineering")
	if err != nil || d.Members == nil || d.Cells == nil {
		t.Fatalf("division %+v %v", d, err)
	}
	c, err := s.CreateCell(d.ID, "Seat host")
	if err != nil {
		t.Fatal(err)
	}
	// Unknown ids are kept; repeats are dropped; order is kept.
	c, err = s.UpdateCell(c.ID, CellPatch{Members: ptr([]string{"b", "a", "app:local-1", "a"}), Lead: ptr("a")})
	if err != nil || c.Lead != "a" || !reflect.DeepEqual(c.Members, []string{"b", "a", "app:local-1"}) {
		t.Fatalf("cell %+v %v", c, err)
	}
	// The lead must be a member; a refused change leaves the cell as it was.
	if _, err := s.UpdateCell(c.ID, CellPatch{Lead: ptr("zed")}); !errors.Is(err, ErrLeadNotMember) || !errors.Is(err, ErrInvalid) {
		t.Fatalf("lead not member: %v", err)
	}
	if got := s.Agencies()[0].Divisions[0].Cells[0]; got.Lead != "a" {
		t.Fatalf("refused change applied: %+v", got)
	}
	// Members and lead together: the lead may be one of the new members.
	if c, err = s.UpdateCell(c.ID, CellPatch{Members: ptr([]string{"x", "y"}), Lead: ptr("y")}); err != nil || c.Lead != "y" {
		t.Fatalf("%+v %v", c, err)
	}
	// An empty lead clears it.
	if c, err = s.UpdateCell(c.ID, CellPatch{Lead: ptr("")}); err != nil || c.Lead != "" {
		t.Fatalf("%+v %v", c, err)
	}
	if c, err = s.UpdateCell(c.ID, CellPatch{Lead: ptr("x")}); err != nil || c.Lead != "x" {
		t.Fatalf("%+v %v", c, err)
	}
	// Removing the lead from the members clears it.
	if c, err = s.UpdateCell(c.ID, CellPatch{Members: ptr([]string{"y"})}); err != nil || c.Lead != "" {
		t.Fatalf("%+v %v", c, err)
	}
	// Name only leaves members alone.
	if c, err = s.UpdateCell(c.ID, CellPatch{Name: ptr("Host")}); err != nil || c.Name != "Host" || !reflect.DeepEqual(c.Members, []string{"y"}) {
		t.Fatalf("%+v %v", c, err)
	}
	// An agent may be in several cells and divisions.
	c2, _ := s.CreateCell(d.ID, "Second")
	if _, err := s.UpdateCell(c2.ID, CellPatch{Members: ptr([]string{"y"})}); err != nil {
		t.Fatal(err)
	}
	if d, err = s.UpdateDivision(d.ID, DivisionPatch{Members: ptr([]string{"y"})}); err != nil || !reflect.DeepEqual(d.Members, []string{"y"}) {
		t.Fatalf("%+v %v", d, err)
	}
	if len(d.Cells) != 2 {
		t.Fatalf("division cells %+v", d.Cells)
	}
}

func TestValidation(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "org.json"))
	a, _ := s.CreateAgency("A")
	d, _ := s.CreateDivision(a.ID, "D")
	c, _ := s.CreateCell(d.ID, "C")
	for name, err := range map[string]error{
		"empty agency name":   func() error { _, err := s.CreateAgency("   "); return err }(),
		"long name":           func() error { _, err := s.CreateAgency(strings.Repeat("é", MaxName+1)); return err }(),
		"rename to empty":     func() error { _, err := s.RenameAgency(a.ID, ""); return err }(),
		"empty division name": func() error { _, err := s.CreateDivision(a.ID, ""); return err }(),
		"division no change":  func() error { _, err := s.UpdateDivision(d.ID, DivisionPatch{}); return err }(),
		"division empty id":   func() error { _, err := s.UpdateDivision(d.ID, DivisionPatch{Members: ptr([]string{""})}); return err }(),
		"cell no change":      func() error { _, err := s.UpdateCell(c.ID, CellPatch{}); return err }(),
		"cell empty name":     func() error { _, err := s.UpdateCell(c.ID, CellPatch{Name: ptr(" ")}); return err }(),
	} {
		if !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := s.CreateAgency(strings.Repeat("é", MaxName)); err != nil {
		t.Errorf("name of MaxName characters: %v", err)
	}
	for name, err := range map[string]error{
		"rename agency":     func() error { _, err := s.RenameAgency("nope", "x"); return err }(),
		"delete agency":     s.DeleteAgency("nope"),
		"division in":       func() error { _, err := s.CreateDivision("nope", "x"); return err }(),
		"update division":   func() error { _, err := s.UpdateDivision("nope", DivisionPatch{Name: ptr("x")}); return err }(),
		"delete division":   s.DeleteDivision("nope"),
		"cell in":           func() error { _, err := s.CreateCell("nope", "x"); return err }(),
		"update cell":       func() error { _, err := s.UpdateCell("nope", CellPatch{Name: ptr("x")}); return err }(),
		"delete cell":       s.DeleteCell("nope"),
		"agency id as cell": s.DeleteCell(a.ID),
	} {
		if !errors.Is(err, ErrNotFound) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestCascadingDeletesAndPersistence(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "org.json")
	s := open(t, path)
	a, _ := s.CreateAgency("A")
	b, _ := s.CreateAgency("B")
	d1, _ := s.CreateDivision(a.ID, "D1")
	d2, _ := s.CreateDivision(a.ID, "D2")
	c1, _ := s.CreateCell(d1.ID, "C1")
	c2, _ := s.CreateCell(d2.ID, "C2")
	if _, err := s.UpdateCell(c2.ID, CellPatch{Members: ptr([]string{"m"}), Lead: ptr("m")}); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteDivision(d1.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.UpdateCell(c1.ID, CellPatch{Name: ptr("x")}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cell of a deleted division: %v", err)
	}
	if err := s.DeleteCell(c2.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateCell(d2.ID, "C3"); err != nil {
		t.Fatal(err)
	}

	// Reopened: the same structure, from the file.
	want := s.Agencies()
	if got := open(t, path).Agencies(); !reflect.DeepEqual(got, want) {
		t.Fatalf("reopened\n got %+v\nwant %+v", got, want)
	}
	if err := s.DeleteAgency(a.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.UpdateDivision(d2.ID, DivisionPatch{Name: ptr("x")}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("division of a deleted agency: %v", err)
	}
	got := open(t, path).Agencies()
	if len(got) != 1 || got[0].ID != b.ID {
		t.Fatalf("after deleting A: %+v", got)
	}
	// The file is the export: schema plus the GET /agencies shape, and no temp files are left.
	raw, _ := os.ReadFile(path)
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil || doc["schema"] != Schema || doc["agencies"] == nil {
		t.Fatalf("file %s: %v", raw, err)
	}
	ents, _ := os.ReadDir(dir)
	if len(ents) != 1 {
		t.Fatalf("files left beside org.json: %v", ents)
	}
	if fi, _ := os.Stat(path); fi.Mode().Perm() != 0o600 {
		t.Fatalf("mode %v", fi.Mode())
	}
}

func TestOpenRefusesBadFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "org.json")
	for _, body := range []string{`{not json`, `{"schema":"seat-host.org/9","agencies":[]}`} {
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(path); err == nil {
			t.Fatalf("opened %s", body)
		}
	}
	// A hand-edited file with nulls and a lead who is not a member reads cleanly.
	if err := os.WriteFile(path, []byte(`{"agencies":[{"id":"a","name":"A","divisions":[{"id":"d","name":"D","cells":[{"id":"c","name":"C","lead":"x"}]}]}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	s := open(t, path)
	b, _ := json.Marshal(s.Agencies())
	if string(b) != `[{"id":"a","name":"A","divisions":[{"id":"d","name":"D","members":[],"cells":[{"id":"c","name":"C","members":[]}]}]}]` {
		t.Fatalf("got %s", b)
	}
}

func TestFailedWriteKeepsState(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "org.json")
	s := open(t, path)
	if _, err := s.CreateAgency("A"); err != nil {
		t.Fatal(err)
	}
	// Make the file's directory unwritable: the change fails and nothing changes.
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.Chmod(dir, 0o700) }()
	if os.Getuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	if _, err := s.CreateAgency("B"); err == nil {
		t.Fatal("write into a read-only directory succeeded")
	}
	if got := s.Agencies(); len(got) != 1 {
		t.Fatalf("state changed after a failed write: %+v", got)
	}
}
