package pipeline

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

const Retained = 50000

var ErrConflict = errors.New("policy revision conflict")
var ErrNotFound = errors.New("decision not found")

type Store struct{ db *sql.DB }

func Open(path string) (*Store, error) {
	// Pre-create with private permissions, including when SQLite later adds WAL files.
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	_ = f.Close()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	_, err = db.Exec(`PRAGMA journal_mode=WAL; PRAGMA busy_timeout=3000; PRAGMA foreign_keys=ON;
 CREATE TABLE IF NOT EXISTS decisions(seq INTEGER PRIMARY KEY AUTOINCREMENT,id TEXT UNIQUE NOT NULL,seat TEXT NOT NULL,session TEXT NOT NULL,run TEXT NOT NULL,message TEXT NOT NULL,at INTEGER NOT NULL,class TEXT NOT NULL,body BLOB NOT NULL);
 CREATE INDEX IF NOT EXISTS decisions_seat ON decisions(seat,seq);
 CREATE INDEX IF NOT EXISTS decisions_message ON decisions(message,seq);
 CREATE INDEX IF NOT EXISTS decisions_run ON decisions(run,seq);
 CREATE INDEX IF NOT EXISTS decisions_time ON decisions(at);
 CREATE INDEX IF NOT EXISTS decisions_class ON decisions(class,seq);
 CREATE TABLE IF NOT EXISTS feedback(seq INTEGER PRIMARY KEY AUTOINCREMENT,decision TEXT NOT NULL REFERENCES decisions(id) ON DELETE CASCADE,body BLOB NOT NULL);
 CREATE INDEX IF NOT EXISTS feedback_decision ON feedback(decision,seq);
 CREATE TABLE IF NOT EXISTS policy(id INTEGER PRIMARY KEY CHECK(id=1),body BLOB NOT NULL);
 CREATE TABLE IF NOT EXISTS denials(seq INTEGER PRIMARY KEY AUTOINCREMENT,seat TEXT NOT NULL,at INTEGER NOT NULL,body BLOB NOT NULL);`)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return &Store{db}, nil
}
func (s *Store) Close() error { return s.db.Close() }
func (s *Store) Save(ctx context.Context, d Decision) error {
	b, err := json.Marshal(d)
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	_, err = tx.ExecContext(ctx, `INSERT INTO decisions(id,seat,session,run,message,at,class,body) VALUES(?,?,?,?,?,?,?,?)`, d.ID, d.Seat, d.Session, d.RunID, d.MessageID, d.At.UnixMicro(), d.Classified[0].Label, b)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `DELETE FROM decisions WHERE seq <= (SELECT seq FROM decisions ORDER BY seq DESC LIMIT 1 OFFSET ?)`, Retained)
	if err != nil {
		return err
	}
	return tx.Commit()
}
func (s *Store) LoadPolicy() (Bundle, error) {
	var raw []byte
	err := s.db.QueryRow(`SELECT body FROM policy WHERE id=1`).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return DefaultBundle(), nil
	}
	if err != nil {
		return Bundle{}, err
	}
	var b Bundle
	err = json.Unmarshal(raw, &b)
	if err == nil {
		err = b.Validate()
	}
	return b, err
}

// SavePolicy is called under Processor.policyMu. Revision compares against the
// cached single-writer copy; the DB transaction commits before publication.
func (s *Store) SavePolicy(ctx context.Context, b Bundle) error {
	raw, err := json.Marshal(b)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `INSERT INTO policy(id,body) VALUES(1,?) ON CONFLICT(id) DO UPDATE SET body=excluded.body`, raw)
	return err
}

type Query struct {
	Seat, Session, Run, Message, Class string
	Since, Until                       time.Time
	After, Before                      int64
	Limit                              int
	Asc                                bool
}
type Row struct {
	Sequence int64 `json:"sequence"`
	Decision
}

func (s *Store) List(ctx context.Context, q Query) ([]Row, error) {
	where := []string{"1=1"}
	args := []any{}
	for _, v := range []struct{ k, v string }{{"seat", q.Seat}, {"session", q.Session}, {"run", q.Run}, {"message", q.Message}, {"class", q.Class}} {
		if v.v != "" {
			where = append(where, v.k+"=?")
			args = append(args, v.v)
		}
	}
	if !q.Since.IsZero() {
		where = append(where, "at>=?")
		args = append(args, q.Since.UnixMicro())
	}
	if !q.Until.IsZero() {
		where = append(where, "at<=?")
		args = append(args, q.Until.UnixMicro())
	}
	if q.After > 0 {
		where = append(where, "seq>?")
		args = append(args, q.After)
	}
	if q.Before > 0 {
		where = append(where, "seq<?")
		args = append(args, q.Before)
	}
	if q.Limit <= 0 || q.Limit > 1000 {
		q.Limit = 100
	}
	args = append(args, q.Limit)
	order := "DESC"
	if q.Asc {
		order = "ASC"
	}
	rows, err := s.db.QueryContext(ctx, `SELECT seq,body FROM decisions WHERE `+strings.Join(where, " AND ")+` ORDER BY seq `+order+` LIMIT ?`, args...)
	if err != nil {
		return nil, err
	}
	out := []Row{}
	for rows.Next() {
		var r Row
		var raw []byte
		if err = rows.Scan(&r.Sequence, &raw); err != nil {
			break
		}
		if err = json.Unmarshal(raw, &r.Decision); err != nil {
			break
		}
		out = append(out, r)
	}
	if err == nil {
		err = rows.Err()
	}
	_ = rows.Close()
	if err != nil {
		return nil, err
	}
	for i := range out {
		out[i].Feedback, err = s.feedback(ctx, out[i].ID)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}
func (s *Store) Get(ctx context.Context, id string) (Decision, error) {
	var raw []byte
	err := s.db.QueryRowContext(ctx, `SELECT body FROM decisions WHERE id=?`, id).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return Decision{}, ErrNotFound
	}
	if err != nil {
		return Decision{}, err
	}
	var d Decision
	if err = json.Unmarshal(raw, &d); err != nil {
		return d, err
	}
	d.Feedback, err = s.feedback(ctx, id)
	return d, err
}
func (s *Store) feedback(ctx context.Context, id string) ([]Feedback, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT body FROM feedback WHERE decision=? ORDER BY seq`, id)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []Feedback
	for rows.Next() {
		var raw []byte
		var f Feedback
		if err = rows.Scan(&raw); err != nil {
			return nil, err
		}
		if err = json.Unmarshal(raw, &f); err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}
func (s *Store) Feedback(ctx context.Context, f Feedback) (Feedback, error) {
	if _, err := s.Get(ctx, f.DecisionID); err != nil {
		return f, err
	}
	f.ID = id("fb_")
	f.At = time.Now().UTC()
	f.Actor = "owner"
	f.Scope = "log-only"
	raw, err := json.Marshal(f)
	if err != nil {
		return f, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return f, err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err = tx.ExecContext(ctx, `INSERT INTO feedback(decision,body) VALUES(?,?)`, f.DecisionID, raw); err != nil {
		return f, err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM feedback WHERE seq <= (SELECT seq FROM feedback ORDER BY seq DESC LIMIT 1 OFFSET ?)`, Retained); err != nil {
		return f, err
	}
	return f, tx.Commit()
}

type Denial struct {
	ID        string    `json:"id"`
	At        time.Time `json:"at"`
	Seat      string    `json:"seat"`
	Session   string    `json:"session"`
	RunID     string    `json:"run_id"`
	Tool      string    `json:"tool"`
	Transport string    `json:"transport"`
	Context   string    `json:"context"`
	Revision  int64     `json:"revision"`
	Reason    string    `json:"reason"`
}

func (s *Store) Deny(ctx context.Context, d Denial) error {
	raw, err := json.Marshal(d)
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err = tx.ExecContext(ctx, `INSERT INTO denials(seat,at,body) VALUES(?,?,?)`, d.Seat, d.At.UnixMicro(), raw); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM denials WHERE seq <= (SELECT seq FROM denials ORDER BY seq DESC LIMIT 1 OFFSET ?)`, Retained); err != nil {
		return err
	}
	return tx.Commit()
}
func (s *Store) Denials(ctx context.Context, seat string) ([]Denial, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT body FROM denials WHERE (?='' OR seat=?) ORDER BY seq DESC LIMIT 1000`, seat, seat)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := []Denial{}
	for rows.Next() {
		var raw []byte
		var d Denial
		if err = rows.Scan(&raw); err != nil {
			return nil, err
		}
		if err = json.Unmarshal(raw, &d); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}
