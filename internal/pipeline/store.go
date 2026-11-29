package pipeline

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"time"

	wire "github.com/hollis-labs/libs/agent/pipeline"
	_ "modernc.org/sqlite"
)

const Retained = 50000

var ErrIdentityConflict = errors.New("subject identity reused with conflicting provenance")
var ErrNotFound = &wire.Error{Schema: wire.ErrorSchema, Code: "not_found", Message: "decision not found"}

type Store struct{ db *sql.DB }

func Open(path string) (*Store, error) {
	f, e := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if e != nil {
		return nil, e
	}
	_ = f.Close()
	db, e := sql.Open("sqlite", path)
	if e != nil {
		return nil, e
	}
	db.SetMaxOpenConns(1)
	_, e = db.Exec(`PRAGMA journal_mode=WAL; PRAGMA busy_timeout=3000; PRAGMA foreign_keys=ON;
 CREATE TABLE IF NOT EXISTS pipeline_events(seq INTEGER PRIMARY KEY AUTOINCREMENT,body BLOB NOT NULL);
 CREATE TABLE IF NOT EXISTS pipeline_decisions(id TEXT PRIMARY KEY,seq INTEGER UNIQUE NOT NULL,body BLOB NOT NULL);
 CREATE TABLE IF NOT EXISTS pipeline_feedback(seq INTEGER PRIMARY KEY AUTOINCREMENT,decision TEXT NOT NULL REFERENCES pipeline_decisions(id) ON DELETE CASCADE,request TEXT NOT NULL,body BLOB NOT NULL,UNIQUE(decision,request));
 CREATE TABLE IF NOT EXISTS pipeline_policy(id INTEGER PRIMARY KEY CHECK(id=1),body BLOB NOT NULL,ack BLOB NOT NULL);
 CREATE TABLE IF NOT EXISTS pipeline_history(revision INTEGER PRIMARY KEY,digest TEXT NOT NULL,body BLOB);
 CREATE TABLE IF NOT EXISTS pipeline_denials(seq INTEGER PRIMARY KEY,body BLOB NOT NULL);
 CREATE TABLE IF NOT EXISTS pipeline_gaps(seq INTEGER PRIMARY KEY,body BLOB NOT NULL);
 CREATE TABLE IF NOT EXISTS pipeline_replays(id TEXT PRIMARY KEY,focus TEXT REFERENCES pipeline_decisions(id) ON DELETE CASCADE,body BLOB NOT NULL);
 CREATE TABLE IF NOT EXISTS pipeline_replay_decisions(replay TEXT NOT NULL REFERENCES pipeline_replays(id) ON DELETE CASCADE,decision TEXT NOT NULL REFERENCES pipeline_decisions(id) ON DELETE CASCADE,PRIMARY KEY(replay,decision));
 CREATE TRIGGER IF NOT EXISTS pipeline_replay_retention BEFORE DELETE ON pipeline_decisions BEGIN DELETE FROM pipeline_replays WHERE id IN (SELECT replay FROM pipeline_replay_decisions WHERE decision=OLD.id); END;
 CREATE TABLE IF NOT EXISTS pipeline_migrations(name TEXT PRIMARY KEY);`)
	if e != nil {
		_ = db.Close()
		return nil, e
	}
	s := &Store{db: db}
	if e = s.migrateLegacy(); e != nil {
		_ = db.Close()
		return nil, e
	}
	return s, nil
}
func (s *Store) Close() error { return s.db.Close() }
func raw(v any) []byte        { b, _ := json.Marshal(v); return b }
func problem(code, message string) *wire.Error {
	return &wire.Error{Schema: wire.ErrorSchema, Code: code, Message: message}
}
func appendEvent(ctx context.Context, tx *sql.Tx, e wire.Event) (uint64, error) {
	e.Schema = wire.EventSchema
	if e.At.IsZero() {
		e.At = time.Now().UTC()
	}
	r, err := tx.ExecContext(ctx, `INSERT INTO pipeline_events(body) VALUES(?)`, []byte(`{}`))
	if err != nil {
		return 0, err
	}
	seq, err := r.LastInsertId()
	if err != nil {
		return 0, err
	}
	e.Seq = uint64(seq)
	if e.Decision != nil {
		e.Decision.Sequence = e.Seq
	}
	if _, err = tx.ExecContext(ctx, `UPDATE pipeline_events SET body=? WHERE seq=?`, raw(e), seq); err != nil {
		return 0, err
	}
	_, err = tx.ExecContext(ctx, `DELETE FROM pipeline_events WHERE seq <= (SELECT seq FROM pipeline_events ORDER BY seq DESC LIMIT 1 OFFSET ?)`, Retained)
	return e.Seq, err
}
func (s *Store) Observe(ctx context.Context, d Decision) (Decision, bool, error) {
	tx, e := s.db.BeginTx(ctx, nil)
	if e != nil {
		return d, false, e
	}
	defer func() { _ = tx.Rollback() }()
	var old []byte
	e = tx.QueryRowContext(ctx, `SELECT body FROM pipeline_decisions WHERE id=?`, d.ID).Scan(&old)
	if e == nil {
		var stored Decision
		if e = json.Unmarshal(old, &stored); e != nil {
			return d, false, e
		}
		source := func(s *string) string {
			if s == nil {
				return ""
			}
			return *s
		}
		if source(stored.SourceRunID) != source(d.SourceRunID) || stored.Output.SHA256 != d.Output.SHA256 {
			return d, false, ErrIdentityConflict
		}
		return stored, false, nil
	}
	if !errors.Is(e, sql.ErrNoRows) {
		return d, false, e
	}
	d.CreatedAt = time.Now().UTC()
	d.Sequence = 1
	if e = d.Validate(); e != nil {
		return d, false, e
	}
	seq, e := appendEvent(ctx, tx, wire.Event{Type: "decision.created", At: d.CreatedAt, Seat: d.Seat, Session: d.Session, ConversationID: d.ConversationID, RunID: d.RunID, MessageID: d.MessageID, DecisionID: d.ID, Decision: &d})
	if e != nil {
		return d, false, e
	}
	d.Sequence = seq
	if _, e = tx.ExecContext(ctx, `INSERT INTO pipeline_decisions(id,seq,body) VALUES(?,?,?)`, d.ID, seq, raw(d)); e != nil {
		return d, false, e
	}
	if _, e = tx.ExecContext(ctx, `DELETE FROM pipeline_decisions WHERE seq <= (SELECT seq FROM pipeline_decisions ORDER BY seq DESC LIMIT 1 OFFSET ?)`, Retained); e != nil {
		return d, false, e
	}
	return d, true, tx.Commit()
}
func (s *Store) Save(ctx context.Context, d Decision) error { _, _, e := s.Observe(ctx, d); return e }
func (s *Store) LoadPolicy() (Bundle, wire.Ack, error) {
	var b Bundle
	var a wire.Ack
	var br, ar []byte
	e := s.db.QueryRow(`SELECT body,ack FROM pipeline_policy WHERE id=1`).Scan(&br, &ar)
	if errors.Is(e, sql.ErrNoRows) {
		return DefaultBundle(), a, nil
	}
	if e == nil {
		e = json.Unmarshal(br, &b)
	}
	if e == nil {
		e = json.Unmarshal(ar, &a)
	}
	if e == nil {
		e = b.Validate()
	}
	return b, a, e
}
func (s *Store) savePolicy(ctx context.Context, b Bundle, a wire.Ack, publish func()) error {
	tx, e := s.db.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer func() { _ = tx.Rollback() }()
	if _, e = tx.ExecContext(ctx, `INSERT INTO pipeline_policy VALUES(1,?,?) ON CONFLICT(id) DO UPDATE SET body=excluded.body,ack=excluded.ack`, raw(b), raw(a)); e != nil {
		return e
	}
	if _, e = tx.ExecContext(ctx, `INSERT INTO pipeline_history VALUES(?,?,?)`, b.Revision, b.Digest, raw(b)); e != nil {
		return e
	}
	if _, e = tx.ExecContext(ctx, `UPDATE pipeline_history SET body=NULL WHERE revision NOT IN (SELECT revision FROM pipeline_history ORDER BY revision DESC LIMIT 20)`); e != nil {
		return e
	}
	if _, e = appendEvent(ctx, tx, wire.Event{Type: "policy.applied", At: a.AppliedAt, Policy: &a}); e != nil {
		return e
	}
	// Readers of events share Processor.policyMu. The durable event is committed
	// with policy; publication happens before that lock is released or ACK returned.
	if e = tx.Commit(); e != nil {
		return e
	}
	publish()
	return nil
}
func (s *Store) Base(ctx context.Context, base wire.Base) (Bundle, error) {
	var b Bundle
	var data []byte
	var digest string
	e := s.db.QueryRowContext(ctx, `SELECT digest,body FROM pipeline_history WHERE revision=?`, base.Revision).Scan(&digest, &data)
	if errors.Is(e, sql.ErrNoRows) || e == nil && len(data) == 0 {
		return b, problem("base_unavailable", "historical policy is no longer retained")
	}
	if e != nil {
		return b, e
	}
	if digest != base.Digest {
		return b, problem("digest_mismatch", "base digest does not match historical policy")
	}
	e = json.Unmarshal(data, &b)
	return b, e
}

type Query struct {
	Seat, Session, Conversation, Run, Message, Class, Urgency, Action, Subject, Completeness, Feedback, Context string
	Runs, Messages                                                                                              []string
	MustSurface                                                                                                 *bool
	ConfidenceLT                                                                                                *float64
	Since, Until                                                                                                time.Time
	After, Before                                                                                               uint64
	Limit                                                                                                       int
	Asc                                                                                                         bool
}
type Row = wire.DecisionSummary

func querySQL(q Query) (string, []any) {
	where := []string{"1=1"}
	args := []any{}
	for _, v := range []struct{ k, v string }{{"seat", q.Seat}, {"session", q.Session}, {"conversation_id", q.Conversation}, {"run_id", q.Run}, {"message_id", q.Message}, {"would_do.action", q.Action}, {"subject.kind", q.Subject}, {"completeness", q.Completeness}, {"context.name", q.Context}} {
		if v.v != "" {
			where = append(where, "json_extract(d.body,'$."+v.k+"')=?")
			args = append(args, v.v)
		}
	}
	for _, v := range []struct{ k, v string }{{"kind", q.Class}, {"urgency", q.Urgency}} {
		if v.v != "" {
			where = append(where, "EXISTS(SELECT 1 FROM json_each(d.body,'$.classified') facet WHERE json_extract(facet.value,'$.facet')=? AND json_extract(facet.value,'$.label')=?)")
			args = append(args, v.k, v.v)
		}
	}

	for _, v := range []struct {
		k string
		v []string
	}{{"run_id", q.Runs}, {"message_id", q.Messages}} {
		if len(v.v) > 0 {
			where = append(where, "json_extract(d.body,'$."+v.k+"') IN ("+strings.TrimSuffix(strings.Repeat("?,", len(v.v)), ",")+")")
			for _, s := range v.v {
				args = append(args, s)
			}
		}
	}
	if q.MustSurface != nil {
		where = append(where, "json_extract(d.body,'$.must_surface')=?")
		args = append(args, *q.MustSurface)
	}
	if q.ConfidenceLT != nil {
		where = append(where, "json_extract(d.body,'$.confidence')<?")
		args = append(args, *q.ConfidenceLT)
	}
	for _, v := range []struct {
		op string
		t  time.Time
	}{{">=", q.Since}, {"<=", q.Until}} {
		if !v.t.IsZero() {
			where = append(where, "julianday(json_extract(d.body,'$.observed_at'))"+v.op+"julianday(?)")
			args = append(args, v.t.UTC().Format(time.RFC3339Nano))
		}
	}
	if q.After > 0 {
		where = append(where, "d.seq>?")
		args = append(args, q.After)
	}
	if q.Before > 0 {
		where = append(where, "d.seq<?")
		args = append(args, q.Before)
	}
	switch q.Feedback {
	case "none":
		where = append(where, "NOT EXISTS(SELECT 1 FROM pipeline_feedback f WHERE f.decision=d.id)")
	case "any":
		where = append(where, "EXISTS(SELECT 1 FROM pipeline_feedback f WHERE f.decision=d.id)")
	case "right", "wrong":
		where = append(where, "(SELECT json_extract(f.body,'$.verdict') FROM pipeline_feedback f WHERE f.decision=d.id ORDER BY f.seq DESC LIMIT 1)=?")
		args = append(args, q.Feedback)
	}
	return strings.Join(where, " AND "), args
}
func (s *Store) Page(ctx context.Context, q Query) (wire.Decisions, error) {
	out := wire.Decisions{Schema: wire.DecisionsSchema, Decisions: []Row{}}
	if q.Limit <= 0 {
		q.Limit = 100
	}
	if q.Limit > 1000 {
		q.Limit = 1000
	}
	tx, e := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if e != nil {
		return out, e
	}
	defer func() { _ = tx.Rollback() }()
	if e = tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq),0) FROM pipeline_events`).Scan(&out.Head); e != nil {
		return out, e
	}
	where, args := querySQL(q)
	args = append(args, q.Limit+1)
	order := "DESC"
	if q.Asc {
		order = "ASC"
	}
	rows, e := tx.QueryContext(ctx, `SELECT d.body,(SELECT COUNT(*) FROM pipeline_feedback f WHERE f.decision=d.id),COALESCE((SELECT json_extract(f.body,'$.verdict') FROM pipeline_feedback f WHERE f.decision=d.id ORDER BY f.seq DESC LIMIT 1),'') FROM pipeline_decisions d WHERE `+where+` ORDER BY d.seq `+order+` LIMIT ?`, args...)
	if e != nil {
		return out, e
	}
	for rows.Next() {
		var d Row
		var data []byte
		if e = rows.Scan(&data, &d.FeedbackCount, &d.LastVerdict); e != nil {
			break
		}
		if e = json.Unmarshal(data, &d.Decision); e != nil {
			break
		}
		out.Decisions = append(out.Decisions, d)
	}
	if e == nil {
		e = rows.Err()
	}
	_ = rows.Close()
	if e != nil {
		return out, e
	}
	if len(out.Decisions) > q.Limit {
		out.HasMore = true
		out.Decisions = out.Decisions[:q.Limit]
	}
	if len(out.Decisions) > 0 {
		out.NextBefore = out.Decisions[len(out.Decisions)-1].Sequence
	}
	return out, tx.Commit()
}
func (s *Store) List(ctx context.Context, q Query) ([]Row, error) {
	p, e := s.Page(ctx, q)
	return p.Decisions, e
}
func (s *Store) Get(ctx context.Context, id string) (Decision, error) {
	var d Decision
	var data []byte
	e := s.db.QueryRowContext(ctx, `SELECT body FROM pipeline_decisions WHERE id=?`, id).Scan(&data)
	if errors.Is(e, sql.ErrNoRows) {
		return d, ErrNotFound
	}
	if e == nil {
		e = json.Unmarshal(data, &d)
	}
	return d, e
}
func (s *Store) Detail(ctx context.Context, id string) (wire.DecisionDetail, error) {
	d, e := s.Get(ctx, id)
	out := wire.DecisionDetail{Decision: d, Feedback: []Feedback{}, Candidates: []string{}}
	if e != nil {
		return out, e
	}
	out.Feedback, e = s.feedback(ctx, id)
	return out, e
}
func (s *Store) feedback(ctx context.Context, id string) ([]Feedback, error) {
	rows, e := s.db.QueryContext(ctx, `SELECT body FROM pipeline_feedback WHERE decision=? ORDER BY seq`, id)
	if e != nil {
		return nil, e
	}
	defer func() { _ = rows.Close() }()
	out := []Feedback{}
	for rows.Next() {
		var data []byte
		var f Feedback
		if e = rows.Scan(&data); e != nil {
			return nil, e
		}
		if e = json.Unmarshal(data, &f); e != nil {
			return nil, e
		}
		out = append(out, f)
	}
	return out, rows.Err()
}
func (s *Store) RecordFeedback(ctx context.Context, id string, r wire.FeedbackRequest) (Feedback, error) {
	var f Feedback
	if e := r.Validate(); e != nil {
		return f, e
	}
	tx, e := s.db.BeginTx(ctx, nil)
	if e != nil {
		return f, e
	}
	defer func() { _ = tx.Rollback() }()
	var data []byte
	e = tx.QueryRowContext(ctx, `SELECT body FROM pipeline_feedback WHERE decision=? AND request=?`, id, r.ClientRequestID).Scan(&data)
	if e == nil {
		e = json.Unmarshal(data, &f)
		f.Replayed = true
		return f, e
	}
	if !errors.Is(e, sql.ErrNoRows) {
		return f, e
	}
	e = tx.QueryRowContext(ctx, `SELECT body FROM pipeline_decisions WHERE id=?`, id).Scan(&data)
	if errors.Is(e, sql.ErrNoRows) {
		return f, ErrNotFound
	}
	if e != nil {
		return f, e
	}
	var d Decision
	if e = json.Unmarshal(data, &d); e != nil {
		return f, e
	}
	f = Feedback{Schema: wire.FeedbackSchema, ID: newID("fb_"), DecisionID: id, At: time.Now().UTC(), Actor: "owner", Verdict: r.Verdict, Reasons: r.Reasons, Corrected: r.Corrected, Comment: r.Comment, Scope: "log-only"}
	if _, e = tx.ExecContext(ctx, `INSERT INTO pipeline_feedback(decision,request,body) VALUES(?,?,?)`, id, r.ClientRequestID, raw(f)); e != nil {
		return f, e
	}
	if _, e = appendEvent(ctx, tx, wire.Event{Type: "feedback.recorded", Seat: d.Seat, Session: d.Session, ConversationID: d.ConversationID, RunID: d.RunID, MessageID: d.MessageID, DecisionID: id, Feedback: &f}); e != nil {
		return f, e
	}
	return f, tx.Commit()
}
func newID(prefix string) string { return id(prefix) }
func (s *Store) Events(ctx context.Context, after uint64) ([]wire.Event, error) {
	tx, e := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if e != nil {
		return nil, e
	}
	defer func() { _ = tx.Rollback() }()
	var oldest uint64
	if e = tx.QueryRowContext(ctx, `SELECT COALESCE(MIN(seq),0) FROM pipeline_events`).Scan(&oldest); e != nil {
		return nil, e
	}
	out := []wire.Event{}
	if oldest > 0 && after < oldest-1 {
		from, to := after, oldest
		out = append(out, wire.Event{Schema: wire.EventSchema, Type: "gap", Seq: oldest - 1, At: time.Now().UTC(), From: &from, To: &to, Reason: "retention"})
	}
	rows, e := tx.QueryContext(ctx, `SELECT body FROM pipeline_events WHERE seq>? ORDER BY seq LIMIT 500`, after)
	if e != nil {
		return nil, e
	}
	for rows.Next() {
		var data []byte
		var ev wire.Event
		if e = rows.Scan(&data); e != nil {
			break
		}
		if e = json.Unmarshal(data, &ev); e != nil {
			break
		}
		out = append(out, ev)
	}
	if e == nil {
		e = rows.Err()
	}
	_ = rows.Close()
	if e != nil {
		return nil, e
	}
	return out, tx.Commit()
}
func (s *Store) Head(ctx context.Context) (uint64, error) {
	var n uint64
	e := s.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(seq),0) FROM pipeline_events`).Scan(&n)
	return n, e
}
func (s *Store) audit(ctx context.Context, ev wire.Event, table string, v any) error {
	tx, e := s.db.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer func() { _ = tx.Rollback() }()
	seq, e := appendEvent(ctx, tx, ev)
	if e != nil {
		return e
	}
	if _, e = tx.ExecContext(ctx, `INSERT INTO `+table+` VALUES(?,?)`, seq, raw(v)); e != nil {
		return e
	}
	if _, e = tx.ExecContext(ctx, `DELETE FROM `+table+` WHERE seq <= (SELECT seq FROM `+table+` ORDER BY seq DESC LIMIT 1 OFFSET ?)`, Retained); e != nil {
		return e
	}
	return tx.Commit()
}
func (s *Store) Deny(ctx context.Context, d Denial) error {
	if e := d.Validate(); e != nil {
		return e
	}
	return s.audit(ctx, wire.Event{Type: "denial.recorded", Seat: d.Seat, Session: d.Session, ConversationID: d.ConversationID, Denial: &d}, "pipeline_denials", d)
}
func (s *Store) Gap(ctx context.Context, g wire.Gap) error {
	if e := g.Validate(); e != nil {
		return e
	}
	return s.audit(ctx, wire.Event{Type: "gap", Seat: g.Seat, Session: g.Session, RunID: g.RunID, MessageID: g.MessageID, Gap: &g}, "pipeline_gaps", g)
}
func (s *Store) Denials(ctx context.Context, seat string) ([]Denial, error) {
	return s.QueryDenials(ctx, seat, "", "", time.Time{}, 0, 1000)
}
func (s *Store) QueryDenials(ctx context.Context, seat, session, tool string, since time.Time, before uint64, limit int) ([]Denial, error) {
	if limit <= 0 {
		limit = 100
	}
	where := []string{"1=1"}
	args := []any{}
	for _, v := range []struct{ k, v string }{{"seat", seat}, {"session", session}, {"tool", tool}} {
		if v.v != "" {
			where = append(where, "json_extract(body,'$."+v.k+"')=?")
			args = append(args, v.v)
		}
	}
	if before > 0 {
		where = append(where, "seq<?")
		args = append(args, before)
	}
	if !since.IsZero() {
		where = append(where, "julianday(json_extract(body,'$.at'))>=julianday(?)")
		args = append(args, since.UTC().Format(time.RFC3339Nano))
	}
	args = append(args, limit)
	rows, e := s.db.QueryContext(ctx, `SELECT body FROM pipeline_denials WHERE `+strings.Join(where, " AND ")+` ORDER BY seq DESC LIMIT ?`, args...)
	if e != nil {
		return nil, e
	}
	defer func() { _ = rows.Close() }()
	out := []Denial{}
	for rows.Next() {
		var data []byte
		var d Denial
		if e = rows.Scan(&data); e != nil {
			return nil, e
		}
		if e = json.Unmarshal(data, &d); e != nil {
			return nil, e
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

func (s *Store) SaveReplay(ctx context.Context, r wire.ReplayReport, decisions []Row) error {
	if e := r.Validate(); e != nil {
		return e
	}
	tx, e := s.db.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer func() { _ = tx.Rollback() }()
	var focus any
	if r.Focus != nil {
		focus = r.Focus.DecisionID
	}
	if _, e = tx.ExecContext(ctx, `INSERT INTO pipeline_replays(id,focus,body) VALUES(?,?,?)`, r.ID, focus, raw(r)); e != nil {
		return e
	}
	for _, d := range decisions {
		if _, e = tx.ExecContext(ctx, `INSERT INTO pipeline_replay_decisions VALUES(?,?)`, r.ID, d.ID); e != nil {
			return e
		}
	}
	if _, e = tx.ExecContext(ctx, `DELETE FROM pipeline_replays WHERE rowid <= (SELECT rowid FROM pipeline_replays ORDER BY rowid DESC LIMIT 1 OFFSET ?)`, Retained); e != nil {
		return e
	}
	return tx.Commit()
}
