package host

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
	"github.com/hollis-labs/libs/agent/chat/sqlitestore"

	"github.com/hollis-skunkworks/tether/internal/lifecycle"
	"github.com/hollis-skunkworks/tether/internal/sockdir"
)

// Principal backfill durability (CW-20261227-0030 F3). A host recorded sessions before
// Record.Principal existed; its launch ledger names who launched one of them (skills.old1) and not the
// other (skills.chat1, opened through the owner routes).
const backfillWho = "agent:ops/a"

func backfillFixture(t *testing.T) (boot, root string) {
	t.Helper()
	boot, root = t.TempDir(), t.TempDir()
	writeSeat(t, boot, "skills", "concurrent")
	data := filepath.Join(root, "data")
	if err := os.MkdirAll(data, 0o700); err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	recs, _ := json.Marshal([]map[string]any{
		{"id": "skills.old1", "seat": "skills", "created_at": at},
		{"id": "skills.chat1", "seat": "skills", "created_at": at.Add(time.Second)},
	})
	line, _ := json.Marshal(map[string]any{"namespace": backfillWho, "launch_id": "launch-old1", "session": "skills.old1",
		"seat": "skills", "state": "started", "created_at": at, "updated_at": at})
	if err := os.WriteFile(filepath.Join(data, "sessions.json"), recs, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(data, "launches.jsonl"), append(line, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	return boot, root
}

func backfillHost(t *testing.T, boot, root string, bound bool, log *bytes.Buffer) (*Host, error) {
	t.Helper()
	if log == nil {
		log = &bytes.Buffer{}
	}
	return New(Config{BootRoot: boot, Root: root, RequireDurablePrincipals: bound, Logger: slog.New(slog.NewTextHandler(log, nil)),
		Adapters: map[string][]string{"claude": {os.Args[0], "-test.run=^$"}}})
}

func onDiskPrincipal(t *testing.T, root, id string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(root, "data", "sessions.json"))
	if err != nil {
		t.Fatal(err)
	}
	var recs []Record
	if err := json.Unmarshal(b, &recs); err != nil {
		t.Fatal(err)
	}
	for _, r := range recs {
		if r.ID == id {
			return r.Principal
		}
	}
	t.Fatalf("%s not on disk", id)
	return ""
}

func health(t *testing.T, h *Host) map[string]any {
	t.Helper()
	srv := httptest.NewServer(h.SessionHandler(http.NotFoundHandler()))
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/health")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var v struct {
		PrincipalBackfill map[string]any `json:"principal_backfill"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&v); err != nil || v.PrincipalBackfill == nil {
		t.Fatalf("health: %v %v", err, v)
	}
	return v.PrincipalBackfill
}

// sessions.json.tmp is a directory: no snapshot can be written (works as root too).
func blockSnapshot(t *testing.T, root string) string {
	t.Helper()
	tmp := filepath.Join(root, "data", "sessions.json.tmp")
	if err := os.Mkdir(tmp, 0o700); err != nil {
		t.Fatal(err)
	}
	return tmp
}

// (a) With lifecycle_bindings configured, an undurable backfill refuses the start and names sessions.json.
func TestBackfillNotDurableRefusesBoundHost(t *testing.T) {
	boot, root := backfillFixture(t)
	tmp := blockSnapshot(t, root)
	h, err := backfillHost(t, boot, root, true, nil)
	if err == nil {
		h.Shutdown()
		t.Fatal("a bound host started with principals that are not durable")
	}
	if !strings.Contains(err.Error(), "sessions.json") || !strings.Contains(err.Error(), "lifecycle_bindings") {
		t.Fatalf("error does not name sessions.json and the reason: %v", err)
	}
	// The fault fixed, the same bound host starts and the principal is on disk.
	if err := os.Remove(tmp); err != nil {
		t.Fatal(err)
	}
	h, err = backfillHost(t, boot, root, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Shutdown()
	if got := onDiskPrincipal(t, root, "skills.old1"); got != backfillWho {
		t.Fatalf("principal on disk = %q", got)
	}
	if hb := health(t, h); hb["durable"] != true || hb["backfilled"] != float64(1) || hb["skipped"] != float64(1) || hb["error"] != "" {
		t.Fatalf("health after the fix: %v", hb)
	}
}

// (b) Without bindings the host serves, logs the error and reports it on GET /health; (c) once the
// fault is fixed the next persist makes the principals durable and clears the error, and a restart
// finds them on disk.
func TestBackfillNotDurableServesUnboundHostAndRecovers(t *testing.T) {
	boot, root := backfillFixture(t)
	tmp := blockSnapshot(t, root)
	var log bytes.Buffer
	h, err := backfillHost(t, boot, root, false, &log)
	if err != nil {
		t.Fatalf("an unbound host refused to start: %v", err)
	}
	if !strings.Contains(log.String(), "principal backfill not durable") {
		t.Fatalf("no error logged: %s", log.String())
	}
	if got, _ := h.Status("skills.old1"); got.Principal != backfillWho {
		t.Fatalf("in-memory principal = %q", got.Principal)
	}
	hb := health(t, h)
	msg, _ := hb["error"].(string)
	if hb["durable"] != false || hb["backfilled"] != float64(1) || hb["skipped"] != float64(1) ||
		!strings.HasPrefix(msg, "sessions.json not durable: ") || strings.Contains(msg, root) {
		t.Fatalf("health while not durable: %v", hb)
	}
	if got := onDiskPrincipal(t, root, "skills.old1"); got != "" {
		t.Fatalf("principal reached the disk although the snapshot is blocked: %q", got)
	}

	// (c) The fault fixed: the next persist writes the in-memory principals and clears the error.
	if err := os.Remove(tmp); err != nil {
		t.Fatal(err)
	}
	if err := h.persist(); err != nil {
		t.Fatal(err)
	}
	if hb := health(t, h); hb["durable"] != true || hb["error"] != "" {
		t.Fatalf("health after the next persist: %v", hb)
	}
	if got := onDiskPrincipal(t, root, "skills.old1"); got != backfillWho {
		t.Fatalf("principal on disk after the next persist = %q", got)
	}
	h.Shutdown()
	// A restart (bound now) finds them durable: nothing left to backfill.
	h, err = backfillHost(t, boot, root, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Shutdown()
	if got, _ := h.Status("skills.old1"); got.Principal != backfillWho {
		t.Fatalf("principal after restart = %q", got.Principal)
	}
	if hb := health(t, h); hb["durable"] != true || hb["backfilled"] != float64(0) || hb["skipped"] != float64(1) {
		t.Fatalf("health after restart: %v", hb)
	}
}

// (d) The backfill runs in New, before SetService reattaches agents that outlived the last host: the
// reattach event already carries the principal the ledger names.
func TestReattachSeesBackfilledPrincipal(t *testing.T) {
	boot, root := t.TempDir(), t.TempDir()
	shims := sockdir.New(t)
	writeSeat(t, boot, "skills", "concurrent")
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := Config{BootRoot: boot, Root: root, Logger: quiet,
		Adapters: map[string][]string{"claude": {os.Args[0], "-test.run=^$"}},
		Shim:     []string{os.Args[0]}, ShimDir: shims}
	start := func(cfg Config) (*Host, *chat.Service, *sqlitestore.Store) {
		h, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		st, err := sqlitestore.Open(context.Background(), filepath.Join(root, "data", "chat.db"))
		if err != nil {
			t.Fatal(err)
		}
		svc, err := chat.NewService(chat.Config{Agents: h.Agents, Log: st, Control: h.Control(st)})
		if err != nil {
			t.Fatal(err)
		}
		h.SetService(svc)
		return h, svc, st
	}
	// A session launched by a build that did not record principals: running, under a shim, no principal.
	a, asvc, ast := start(cfg)
	st, err := a.OpenSession(context.Background(), "skills")
	if err != nil {
		t.Fatal(err)
	}
	s := a.session(st.ID)
	if err := s.ensureRunning(); err != nil {
		t.Fatal(err)
	}
	if s.record().Principal != "" {
		t.Fatalf("fixture: owner-opened session has principal %q", s.record().Principal)
	}
	line, _ := json.Marshal(map[string]any{"namespace": backfillWho, "launch_id": "launch-d1", "session": st.ID,
		"seat": "skills", "state": "started", "created_at": time.Now().UTC(), "updated_at": time.Now().UTC()})
	if err := os.WriteFile(filepath.Join(root, "data", "launches.jsonl"), append(line, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	// Deploy: the host goes, the agent stays.
	a.BeginShutdown()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_ = asvc.Close(ctx)
	cancel()
	a.Shutdown()
	_ = ast.Close()

	bus := lifecycle.New(lifecycle.Options{Log: quiet, Backoff: time.Millisecond})
	ev := &events{}
	bus.Subscribe("test", ev)
	defer bus.Close(time.Second)
	cfg.Lifecycle = bus
	b, bsvc, bst := start(cfg)
	defer func() {
		_ = b.ArchiveBy(st.ID, "system") // ends the agent
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = bsvc.Close(ctx)
		b.Shutdown()
		_ = bst.Close()
	}()
	got := ev.wait(t, lifecycle.Reattached)
	if got.Session != st.ID || got.Principal != backfillWho {
		t.Fatalf("reattach event: session %s principal %q, want %s %q", got.Session, got.Principal, st.ID, backfillWho)
	}
	if p := onDiskPrincipal(t, root, st.ID); p != backfillWho {
		t.Fatalf("principal on disk = %q", p)
	}
}

// While a backfill is not durable, the retry that clears the error must fsync the snapshot and its
// directory: an ordinary persist goes through the durable path, a retry whose sync fails keeps
// durable=false with that error, and only a synced retry clears it. Once durable, ordinary persists
// are back to the plain write (no sync).
func TestBackfillRetryClearsOnlyAfterSync(t *testing.T) {
	boot, root := backfillFixture(t)
	tmp := blockSnapshot(t, root)
	h, err := backfillHost(t, boot, root, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Shutdown()
	if err := os.Remove(tmp); err != nil {
		t.Fatal(err)
	}
	syncs := 0
	h.syncFile = func(f *os.File) error {
		syncs++
		return &os.PathError{Op: "sync", Path: f.Name(), Err: syscall.EIO}
	}
	if err := h.persist(); err == nil {
		t.Fatal("a retry whose sync failed reported success")
	}
	hb := health(t, h)
	if msg, _ := hb["error"].(string); hb["durable"] != false || !strings.Contains(msg, "sync") || syncs == 0 {
		t.Fatalf("after a failed sync: syncs %d, health %v", syncs, hb)
	}
	if got := onDiskPrincipal(t, root, "skills.old1"); got != "" {
		t.Fatalf("a snapshot whose sync failed replaced sessions.json: %q", got)
	}

	syncs = 0
	h.syncFile = func(f *os.File) error { syncs++; return f.Sync() }
	if err := h.persist(); err != nil {
		t.Fatal(err)
	}
	if hb := health(t, h); hb["durable"] != true || hb["error"] != "" || syncs < 2 {
		t.Fatalf("after a synced retry: syncs %d (file and directory expected), health %v", syncs, hb)
	}
	if got := onDiskPrincipal(t, root, "skills.old1"); got != backfillWho {
		t.Fatalf("principal on disk = %q", got)
	}
	syncs = 0
	if err := h.persist(); err != nil || syncs != 0 {
		t.Fatalf("an ordinary persist once durable: err %v, syncs %d (want the plain write)", err, syncs)
	}
}

// A retry whose directory sync failed after the rename leaves principals on disk that were never synced.
// A new process finds nothing to backfill, so New syncs sessions.json and its directory once before
// durable can be reported: a failed startup sync is durable=false (unbound) or a refused start (bound),
// a working one reports durable.
func TestBackfillDurableAcrossRestartNeedsStartupSync(t *testing.T) {
	boot, root := backfillFixture(t)
	dirSyncFails := func(f *os.File) error {
		if fi, err := f.Stat(); err == nil && fi.IsDir() {
			return &os.PathError{Op: "sync", Path: f.Name(), Err: syscall.EIO}
		}
		return f.Sync()
	}
	newHost := func(bound bool, sync func(*os.File) error) (*Host, error) {
		return New(Config{BootRoot: boot, Root: root, RequireDurablePrincipals: bound, syncFile: sync,
			Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
			Adapters: map[string][]string{"claude": {os.Args[0], "-test.run=^$"}}})
	}
	// A failed backfill, then a retry whose directory sync fails after the rename.
	tmp := blockSnapshot(t, root)
	h, err := newHost(false, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(tmp); err != nil {
		t.Fatal(err)
	}
	h.syncFile = dirSyncFails
	if err := h.persist(); err == nil {
		t.Fatal("a retry whose directory sync failed reported success")
	}
	if got := onDiskPrincipal(t, root, "skills.old1"); got != backfillWho {
		t.Fatalf("fixture: the rename should have made the principal visible on disk, got %q", got)
	}
	if hb := health(t, h); hb["durable"] != false {
		t.Fatalf("health after the failed directory sync: %v", hb)
	}
	h.Shutdown()

	// New process, directory sync still failing: unbound serves with durable=false, bound refuses.
	h, err = newHost(false, dirSyncFails)
	if err != nil {
		t.Fatalf("an unbound host refused to start: %v", err)
	}
	hb := health(t, h)
	if msg, _ := hb["error"].(string); hb["durable"] != false || hb["backfilled"] != float64(0) || !strings.Contains(msg, "sync") {
		t.Fatalf("restart with a failing directory sync reports %v", hb)
	}
	h.Shutdown()
	if h, err = newHost(true, dirSyncFails); err == nil {
		h.Shutdown()
		t.Fatal("a bound host started although sessions.json could not be synced")
	} else if !strings.Contains(err.Error(), "sessions.json") {
		t.Fatalf("refusal does not name sessions.json: %v", err)
	}

	// New process, sync working: durable only after its startup sync of the file and the directory.
	syncs := 0
	h, err = newHost(true, func(f *os.File) error { syncs++; return f.Sync() })
	if err != nil {
		t.Fatal(err)
	}
	defer h.Shutdown()
	if hb := health(t, h); hb["durable"] != true || hb["error"] != "" || syncs < 2 {
		t.Fatalf("restart with a working sync: syncs %d, health %v", syncs, hb)
	}
}
