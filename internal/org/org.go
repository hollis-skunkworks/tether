// Package org keeps the owner's Agency > Division > Cell structure the chat roster filters by.
// For now it only scopes what a roster shows: no authorisation, no per-agency data, no effect
// on messaging. Members are seat ids kept as opaque strings (an app's own in-app seats too), and
// an agent may sit in any number of agencies, divisions and cells.
//
// The structure is one JSON document, written atomically. The file has the same shape as
// GET /agencies plus a schema line, so exporting it is copying the file.
package org

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"unicode/utf8"
)

// Schema is the file's schema line.
const Schema = "seat-host.org/1"

// MaxName is the longest name accepted, in characters.
const MaxName = 200

// Errors. Every validation error wraps ErrInvalid.
var (
	ErrNotFound      = errors.New("not found")
	ErrInvalid       = errors.New("invalid")
	ErrLeadNotMember = fmt.Errorf("%w: lead must be one of the cell's members", ErrInvalid)
)

// Cell is a team: members, at most one of them its lead.
type Cell struct {
	ID      string   `json:"id"`
	Name    string   `json:"name"`
	Lead    string   `json:"lead,omitempty"`
	Members []string `json:"members"`
}

// Division is a department: members held directly, and cells.
type Division struct {
	ID      string   `json:"id"`
	Name    string   `json:"name"`
	Members []string `json:"members"`
	Cells   []Cell   `json:"cells"`
}

// Agency is a tenant (for now only a roster filter).
type Agency struct {
	ID        string     `json:"id"`
	Name      string     `json:"name"`
	Divisions []Division `json:"divisions"`
}

// Doc is the stored document.
type Doc struct {
	Schema   string   `json:"schema"`
	Agencies []Agency `json:"agencies"`
}

// Store is the structure, kept in one file.
type Store struct {
	mu   sync.Mutex
	path string
	doc  Doc
}

// Open loads path; a missing file is an empty structure (nothing is written until a change).
func Open(path string) (*Store, error) {
	s := &Store{path: path, doc: Doc{Schema: Schema, Agencies: []Agency{}}}
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return nil, err
	}
	var d Doc
	if err := json.Unmarshal(b, &d); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if d.Schema != "" && d.Schema != Schema {
		return nil, fmt.Errorf("%s: unknown schema %q", path, d.Schema)
	}
	d.Schema = Schema
	s.doc = normalize(d)
	return s, nil
}

// Path is the file the structure is kept in.
func (s *Store) Path() string { return s.path }

// Agencies is a copy of the whole structure.
func (s *Store) Agencies() []Agency {
	s.mu.Lock()
	defer s.mu.Unlock()
	return clone(s.doc).Agencies
}

// CreateAgency adds an agency.
func (s *Store) CreateAgency(name string) (Agency, error) {
	name, err := cleanName(name)
	if err != nil {
		return Agency{}, err
	}
	var out Agency
	err = s.update(func(d *Doc) error {
		out = Agency{ID: newID("agy"), Name: name, Divisions: []Division{}}
		d.Agencies = append(d.Agencies, out)
		return nil
	})
	return out, err
}

// RenameAgency sets an agency's name.
func (s *Store) RenameAgency(id, name string) (Agency, error) {
	name, err := cleanName(name)
	if err != nil {
		return Agency{}, err
	}
	var out Agency
	err = s.update(func(d *Doc) error {
		a := findAgency(d, id)
		if a == nil {
			return notFound("agency", id)
		}
		a.Name = name
		out = cloneAgency(*a)
		return nil
	})
	return out, err
}

// DeleteAgency removes an agency with its divisions and cells.
func (s *Store) DeleteAgency(id string) error {
	return s.update(func(d *Doc) error {
		for i := range d.Agencies {
			if d.Agencies[i].ID == id {
				d.Agencies = append(d.Agencies[:i], d.Agencies[i+1:]...)
				return nil
			}
		}
		return notFound("agency", id)
	})
}

// CreateDivision adds a division to an agency.
func (s *Store) CreateDivision(agency, name string) (Division, error) {
	name, err := cleanName(name)
	if err != nil {
		return Division{}, err
	}
	var out Division
	err = s.update(func(d *Doc) error {
		a := findAgency(d, agency)
		if a == nil {
			return notFound("agency", agency)
		}
		out = Division{ID: newID("div"), Name: name, Members: []string{}, Cells: []Cell{}}
		a.Divisions = append(a.Divisions, out)
		return nil
	})
	return out, err
}

// DivisionPatch changes a division; nil fields are left as they are.
type DivisionPatch struct {
	Name    *string
	Members *[]string
}

// UpdateDivision applies p.
func (s *Store) UpdateDivision(id string, p DivisionPatch) (Division, error) {
	var name string
	var members []string
	var err error
	if p.Name == nil && p.Members == nil {
		return Division{}, fmt.Errorf("%w: nothing to change", ErrInvalid)
	}
	if p.Name != nil {
		if name, err = cleanName(*p.Name); err != nil {
			return Division{}, err
		}
	}
	if p.Members != nil {
		if members, err = cleanMembers(*p.Members); err != nil {
			return Division{}, err
		}
	}
	var out Division
	err = s.update(func(d *Doc) error {
		v := findDivision(d, id)
		if v == nil {
			return notFound("division", id)
		}
		if p.Name != nil {
			v.Name = name
		}
		if p.Members != nil {
			v.Members = members
		}
		out = cloneDivision(*v)
		return nil
	})
	return out, err
}

// DeleteDivision removes a division with its cells.
func (s *Store) DeleteDivision(id string) error {
	return s.update(func(d *Doc) error {
		for ai := range d.Agencies {
			ds := d.Agencies[ai].Divisions
			for i := range ds {
				if ds[i].ID == id {
					d.Agencies[ai].Divisions = append(ds[:i], ds[i+1:]...)
					return nil
				}
			}
		}
		return notFound("division", id)
	})
}

// CreateCell adds a cell to a division.
func (s *Store) CreateCell(division, name string) (Cell, error) {
	name, err := cleanName(name)
	if err != nil {
		return Cell{}, err
	}
	var out Cell
	err = s.update(func(d *Doc) error {
		v := findDivision(d, division)
		if v == nil {
			return notFound("division", division)
		}
		out = Cell{ID: newID("cel"), Name: name, Members: []string{}}
		v.Cells = append(v.Cells, out)
		return nil
	})
	return out, err
}

// CellPatch changes a cell; nil fields are left as they are. Members apply before Lead: a
// lead left out of the new members is cleared, and a Lead given must be among the members
// the cell ends up with. An empty Lead clears it.
type CellPatch struct {
	Name    *string
	Lead    *string
	Members *[]string
}

// UpdateCell applies p.
func (s *Store) UpdateCell(id string, p CellPatch) (Cell, error) {
	var name string
	var members []string
	var err error
	if p.Name == nil && p.Lead == nil && p.Members == nil {
		return Cell{}, fmt.Errorf("%w: nothing to change", ErrInvalid)
	}
	if p.Name != nil {
		if name, err = cleanName(*p.Name); err != nil {
			return Cell{}, err
		}
	}
	if p.Members != nil {
		if members, err = cleanMembers(*p.Members); err != nil {
			return Cell{}, err
		}
	}
	var out Cell
	err = s.update(func(d *Doc) error {
		c := findCell(d, id)
		if c == nil {
			return notFound("cell", id)
		}
		next := cloneCell(*c)
		if p.Name != nil {
			next.Name = name
		}
		if p.Members != nil {
			next.Members = members
			if !contains(next.Members, next.Lead) {
				next.Lead = ""
			}
		}
		if p.Lead != nil {
			if *p.Lead != "" && !contains(next.Members, *p.Lead) {
				return ErrLeadNotMember
			}
			next.Lead = *p.Lead
		}
		*c = next
		out = cloneCell(next)
		return nil
	})
	return out, err
}

// DeleteCell removes a cell.
func (s *Store) DeleteCell(id string) error {
	return s.update(func(d *Doc) error {
		for ai := range d.Agencies {
			for di := range d.Agencies[ai].Divisions {
				cs := d.Agencies[ai].Divisions[di].Cells
				for i := range cs {
					if cs[i].ID == id {
						d.Agencies[ai].Divisions[di].Cells = append(cs[:i], cs[i+1:]...)
						return nil
					}
				}
			}
		}
		return notFound("cell", id)
	})
}

// update applies fn to a copy and, when it succeeds, writes the copy and keeps it. On any
// error the stored structure is unchanged.
func (s *Store) update(fn func(*Doc) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	next := clone(s.doc)
	if err := fn(&next); err != nil {
		return err
	}
	if err := write(s.path, next); err != nil {
		return err
	}
	s.doc = next
	return nil
}

// write replaces path atomically: a synced temp file in the same directory, renamed over it.
func write(path string, d Doc) error {
	b, err := json.MarshalIndent(d, "", "  ")
	if err != nil {
		return err
	}
	b = append(b, '\n')
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, filepath.Base(path)+".tmp*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer func() { _ = os.Remove(tmp) }() // no-op after the rename
	if _, err = f.Write(b); err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Chmod(tmp, 0o600)
	}
	if err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	if df, err := os.Open(dir); err == nil {
		_ = df.Sync()
		_ = df.Close()
	}
	return nil
}

func notFound(what, id string) error { return fmt.Errorf("%w: %s %s", ErrNotFound, what, id) }

func cleanName(name string) (string, error) {
	name = strings.TrimSpace(name)
	switch {
	case name == "":
		return "", fmt.Errorf("%w: name is required", ErrInvalid)
	case utf8.RuneCountInString(name) > MaxName:
		return "", fmt.Errorf("%w: name is longer than %d characters", ErrInvalid, MaxName)
	}
	return name, nil
}

// cleanMembers keeps the ids as given, in order, without repeats. Ids are opaque: unknown
// ones are kept; only an empty id is refused.
func cleanMembers(in []string) ([]string, error) {
	out := make([]string, 0, len(in))
	for _, m := range in {
		if m == "" {
			return nil, fmt.Errorf("%w: members cannot contain an empty id", ErrInvalid)
		}
		if !contains(out, m) {
			out = append(out, m)
		}
	}
	return out, nil
}

func contains(xs []string, x string) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}

func newID(prefix string) string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return prefix + "_" + hex.EncodeToString(b[:])
}

func findAgency(d *Doc, id string) *Agency {
	for i := range d.Agencies {
		if d.Agencies[i].ID == id {
			return &d.Agencies[i]
		}
	}
	return nil
}

func findDivision(d *Doc, id string) *Division {
	for ai := range d.Agencies {
		for di := range d.Agencies[ai].Divisions {
			if d.Agencies[ai].Divisions[di].ID == id {
				return &d.Agencies[ai].Divisions[di]
			}
		}
	}
	return nil
}

func findCell(d *Doc, id string) *Cell {
	for ai := range d.Agencies {
		for di := range d.Agencies[ai].Divisions {
			cs := d.Agencies[ai].Divisions[di].Cells
			for ci := range cs {
				if cs[ci].ID == id {
					return &cs[ci]
				}
			}
		}
	}
	return nil
}

// normalize gives every list a non-nil value, so the JSON always has arrays.
func normalize(d Doc) Doc {
	if d.Agencies == nil {
		d.Agencies = []Agency{}
	}
	for ai := range d.Agencies {
		a := &d.Agencies[ai]
		if a.Divisions == nil {
			a.Divisions = []Division{}
		}
		for di := range a.Divisions {
			v := &a.Divisions[di]
			if v.Members == nil {
				v.Members = []string{}
			}
			if v.Cells == nil {
				v.Cells = []Cell{}
			}
			for ci := range v.Cells {
				c := &v.Cells[ci]
				if c.Members == nil {
					c.Members = []string{}
				}
				if !contains(c.Members, c.Lead) {
					c.Lead = ""
				}
			}
		}
	}
	return d
}

func clone(d Doc) Doc {
	out := Doc{Schema: d.Schema, Agencies: make([]Agency, len(d.Agencies))}
	for i, a := range d.Agencies {
		out.Agencies[i] = cloneAgency(a)
	}
	return out
}

func cloneAgency(a Agency) Agency {
	out := Agency{ID: a.ID, Name: a.Name, Divisions: make([]Division, len(a.Divisions))}
	for i, v := range a.Divisions {
		out.Divisions[i] = cloneDivision(v)
	}
	return out
}

func cloneDivision(v Division) Division {
	out := Division{ID: v.ID, Name: v.Name, Members: append([]string{}, v.Members...), Cells: make([]Cell, len(v.Cells))}
	for i, c := range v.Cells {
		out.Cells[i] = cloneCell(c)
	}
	return out
}

func cloneCell(c Cell) Cell {
	return Cell{ID: c.ID, Name: c.Name, Lead: c.Lead, Members: append([]string{}, c.Members...)}
}
