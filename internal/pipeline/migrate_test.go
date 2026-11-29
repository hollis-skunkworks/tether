package pipeline

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"

	wire "github.com/hollis-labs/libs/agent/pipeline"
	"github.com/hollis-labs/libs/agent/pipeline/pipelinetest"
)

func TestLegacyMigrationPreservesRestrictionsAndEvidence(t *testing.T) {
	for _, name := range []string{"Read", "read_*"} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "pipeline.db")
			db, e := sql.Open("sqlite", path)
			if e != nil {
				t.Fatal(e)
			}
			_, e = db.Exec(`CREATE TABLE policy(id INTEGER PRIMARY KEY,body BLOB);CREATE TABLE decisions(id TEXT,body BLOB);INSERT INTO decisions VALUES('old','historical evidence')`)
			if e != nil {
				t.Fatal(e)
			}
			_, e = db.Exec(`INSERT INTO policy VALUES(1,?)`, `{"version":1,"revision":4,"mode":"shadow","owner_rules":[],"delivery":{"module":{},"app":{},"owner":{}},"active_context":{"profile":"focus","slots":[],"clues":[],"tools_only":["`+name+`"]}}`)
			if e != nil {
				t.Fatal(e)
			}
			_ = db.Close()
			p, e := New(path, nil)
			if strings.Contains(name, "*") {
				if e == nil {
					_ = p.Close()
					t.Fatal("silently widened a legacy glob")
				}
				return
			}
			if e != nil {
				t.Fatal(e)
			}
			if p.Policy().Revision != 4 || !p.Allows("Read") || p.Allows("Write") || !p.Allows("card_ask") {
				t.Fatal("legacy restrictions lost")
			}
			var body string
			if e = p.Store.db.QueryRow(`SELECT body FROM decisions WHERE id='old'`).Scan(&body); e != nil || body != "historical evidence" {
				t.Fatal("legacy evidence changed", e)
			}
			page, e := p.Store.Page(context.Background(), Query{})
			if e != nil || len(page.Decisions) != 0 {
				t.Fatal("legacy data misrepresented as contract decisions", e)
			}
			events, e := p.Store.Events(context.Background(), 0)
			if e != nil || len(events) != 2 || events[1].Gap == nil || events[1].Gap.Reason != "tainted" {
				t.Fatal(events, e)
			}
			b := pipelinetest.Bundle(t, 5)
			if _, e = p.InstallPolicy(context.Background(), b, false); e == nil {
				t.Fatal("migration did not latch writer")
			}
			if _, e = p.InstallPolicy(context.Background(), b, true); e != nil {
				t.Fatal(e)
			}
			head, _ := p.Store.Head(context.Background())
			_ = p.Close()
			p, e = New(path, nil)
			if e != nil {
				t.Fatal(e)
			}
			defer func() { _ = p.Close() }()
			after, _ := p.Store.Head(context.Background())
			if head != after || p.Policy().Writer != b.Writer {
				t.Fatal("migration repeated")
			}
			if _, e = p.Store.Base(context.Background(), wire.Base{Revision: 5, Digest: b.Digest}); e != nil {
				t.Fatal(e)
			}
		})
	}
}
