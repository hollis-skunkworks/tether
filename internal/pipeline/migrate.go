package pipeline

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	wire "github.com/hollis-labs/libs/agent/pipeline"
)

// Legacy rows cannot be truthfully backfilled with a conversation or full-text
// hash. Preserve all old tables, record a coverage gap, and migrate policy only.
func (s *Store) migrateLegacy() error {
	tx, e := s.db.Begin()
	if e != nil {
		return e
	}
	defer func() { _ = tx.Rollback() }()
	var n int
	if e := tx.QueryRow(`SELECT COUNT(*) FROM pipeline_migrations WHERE name='pr2'`).Scan(&n); e != nil {
		return e
	}
	if n > 0 {
		return nil
	}
	if e := tx.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='policy'`).Scan(&n); e != nil {
		return e
	}
	if n > 0 {
		var data []byte
		e := tx.QueryRow(`SELECT body FROM policy WHERE id=1`).Scan(&data)
		if e != nil && !errors.Is(e, sql.ErrNoRows) {
			return e
		}
		if e == nil {
			var old struct {
				Revision   uint64 `json:"revision"`
				Mode       string `json:"mode"`
				OwnerRules []struct {
					Name, Seat, Kind, Urgency, Why, Contains string
					Hint                                     string `json:"kind_hint"`
					NeedsOwner                               bool   `json:"needs_owner"`
				} `json:"owner_rules"`
				Delivery wire.Delivery   `json:"delivery"`
				Active   json.RawMessage `json:"active_context"`
			}
			if e = json.Unmarshal(data, &old); e != nil {
				return e
			}
			var c struct {
				Profile   string   `json:"profile"`
				Slots     []string `json:"slots"`
				Clues     []string `json:"clues"`
				ToolsOnly []string `json:"tools_only"`
			}
			if e = json.Unmarshal(old.Active, &c); e != nil {
				return e
			}
			for _, name := range c.ToolsOnly {
				if strings.ContainsAny(name, "*?[") {
					return fmt.Errorf("legacy policy has glob %q; replace with reviewed exact tool names before upgrading (legacy tables preserved)", name)
				}
			}
			b := DefaultBundle()
			b.Writer = "seat-host/legacy"
			b.Revision = max(1, old.Revision)
			b.Mode = old.Mode
			b.Delivery = old.Delivery
			for i, r := range old.OwnerRules {
				b.OwnerRules = append(b.OwnerRules, wire.ClassRule{ID: fmt.Sprintf("legacy-%d", i), Name: r.Name, Seat: r.Seat, KindHint: r.Hint, Contains: r.Contains, Kind: r.Kind, Urgency: r.Urgency, NeedsOwner: r.NeedsOwner, Why: r.Why, Enabled: true})
			}
			snap := &b.Scopes[0].Snapshot
			snap.Name = c.Profile
			snap.Slots = c.Slots
			snap.Clues = c.Clues
			snap.ToolsRestricted = c.ToolsOnly != nil
			snap.ToolsOnly = c.ToolsOnly
			snap.ID, _ = wire.SnapshotID(*snap)
			b.Digest, _ = wire.Digest(wire.PolicyBundle(b))
			if e = b.Validate(); e != nil {
				return e
			}
			a := ackFor(b, time.Now().UTC())
			if _, e = tx.Exec(`INSERT INTO pipeline_policy VALUES(1,?,?)`, raw(b), raw(a)); e != nil {
				return e
			}
			if _, e = tx.Exec(`INSERT INTO pipeline_history VALUES(?,?,?)`, b.Revision, b.Digest, raw(b)); e != nil {
				return e
			}
			if _, e = appendEvent(context.Background(), tx, wire.Event{Type: "policy.applied", At: a.AppliedAt, Policy: &a}); e != nil {
				return e
			}
		}
		g := wire.Gap{Schema: wire.GapSchema, ID: id("gap_"), At: time.Now().UTC(), Reason: "tainted"}
		seq, e := appendEvent(context.Background(), tx, wire.Event{Type: "gap", Gap: &g})
		if e != nil {
			return e
		}
		if _, e = tx.Exec(`INSERT INTO pipeline_gaps VALUES(?,?)`, seq, raw(g)); e != nil {
			return e
		}
	}
	_, e = tx.Exec(`INSERT INTO pipeline_migrations(name) VALUES('pr2')`)
	if e != nil {
		return e
	}
	return tx.Commit()
}
