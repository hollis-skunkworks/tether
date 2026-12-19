package host

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
	"github.com/hollis-labs/libs/agent/chat/memstore"
	libauth "github.com/hollis-labs/libs/security/auth"
	streamhub "github.com/hollis-labs/libs/ui/ui-go/streamhub"

	"github.com/hollis-skunkworks/tether/internal/ledger"
	"github.com/hollis-skunkworks/tether/internal/lifecycle"
	"github.com/hollis-skunkworks/tether/internal/workspace"

	"github.com/hollis-skunkworks/tether/internal/sockdir"
)

// engineEnv is a host with the launch API behind a stand-in guard (X-Test-Principal).
type engineEnv struct {
	t   *testing.T
	h   *Host
	l   *Launcher
	srv *httptest.Server
	ev  *events
}

func newEngineEnv(t *testing.T, mut func(*Config)) *engineEnv {
	t.Helper()
	boot := t.TempDir()
	writeSeat(t, boot, "skills", "concurrent")
	writeSeat(t, boot, "designer", "continuity")
	bus := lifecycle.New(lifecycle.Options{Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Backoff: time.Millisecond})
	ev := &events{}
	bus.Subscribe("test", ev)
	cfg := Config{BootRoot: boot, Root: t.TempDir(), Lifecycle: bus, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Adapters: map[string][]string{"claude": {os.Args[0], "-test.run=^$"}}}
	if mut != nil {
		mut(&cfg)
	}
	h, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	svc, err := chat.NewService(chat.Config{Agents: h.Agents, Log: streamhub.NewMemoryLog(), Control: h.Control(memstore.NewControl())})
	if err != nil {
		t.Fatal(err)
	}
	h.SetService(svc)
	journal := lifecycle.NewJournal(1000, "test")
	bus.Subscribe("journal", journal)
	l, err := h.NewLauncher(journal)
	if err != nil {
		t.Fatal(err)
	}
	inner := l.Handler()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if who := r.Header.Get("X-Test-Principal"); who != "" {
			r = r.WithContext(libauth.WithPrincipal(r.Context(), libauth.Principal{Verified: true, ID: who}))
		}
		inner.ServeHTTP(w, r)
	}))
	t.Cleanup(func() { srv.Close(); h.Shutdown(); bus.Close(time.Second); unlockWorkspaces(cfg.Root) })
	return &engineEnv{t: t, h: h, l: l, srv: srv, ev: ev}
}

func (e *engineEnv) do(method, path, body string) (int, map[string]any) {
	e.t.Helper()
	req, _ := http.NewRequest(method, e.srv.URL+path, strings.NewReader(body))
	req.Header.Set("X-Test-Principal", "agent:ops/a")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	var v map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&v)
	return resp.StatusCode, v
}

const workerRuntime = `"runtime":{"adapter":"claude","label":"worker","env":{"SEATHOST_FAKE_ACP":"1"}}`

func procEnv(t *testing.T, pid int) string {
	t.Helper()
	b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/environ")
	if err != nil {
		t.Skip("no /proc environ:", err)
	}
	return string(b)
}

func (e *engineEnv) pid(id string) int {
	e.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if st, err := e.h.Status(id); err == nil && st.PID != 0 {
			return st.PID
		}
		time.Sleep(20 * time.Millisecond)
	}
	e.t.Fatalf("session %s never started", id)
	return 0
}

// Proof "Standalone engine" and "Independent instances": seat-less launches with no Ops, Fleet,
// Registry, identity or events; each its own private workspace, HOME and runtime state; idle
// sessions never refuse a new launch.
func TestEngineSeatlessLaunchesAreIndependentAndIsolated(t *testing.T) {
	t.Setenv("TETHER_SESSION_ID", "outer-session") // the host itself runs inside a managed session
	t.Setenv("SUBSTRATE_CONFIG", "/outer/host/config.json")
	e := newEngineEnv(t, nil)
	ids, cwds := map[string]bool{}, map[string]bool{}
	for i := 0; i < 5; i++ {
		code, rc := e.do("POST", "/sessions", `{`+workerRuntime+`}`)
		if code != 200 {
			t.Fatalf("launch %d: %d %v", i, code, rc)
		}
		id, cwd := rc["id"].(string), rc["cwd"].(string)
		if ids[id] || cwds[cwd] || !strings.HasPrefix(id, "worker.") {
			t.Fatalf("launch %d reused an id or cwd: %v", i, rc)
		}
		ids[id], cwds[cwd] = true, true
		ws, _ := rc["workspace"].(map[string]any)
		prot, _ := ws["protection"].(map[string]any)
		if ws["isolated"] != true || ws["mode"] != "new" || prot["enforced"] != false || rc["launch_state"] == "" || rc["controls"] == nil || rc["host"] == "" {
			t.Fatalf("receipt: %v", rc)
		}
		pid := e.pid(id)
		if got, err := os.Readlink(fmt.Sprintf("/proc/%d/cwd", pid)); err == nil && got != cwd {
			t.Fatalf("agent cwd %s, receipt cwd %s", got, cwd)
		}
		env := procEnv(t, pid)
		if !strings.Contains(env, "TETHER_SESSION_ID="+id+"\x00") || strings.Contains(env, "outer-session") || strings.Contains(env, "/outer/host/config.json") {
			t.Fatalf("agent env carries the wrong session id")
		}
		if !strings.Contains(env, "HOME="+filepath.Join(filepath.Dir(cwd), "home")+"\x00") || !strings.Contains(env, "CLAUDE_CONFIG_DIR="+filepath.Join(filepath.Dir(cwd), "runtime")) {
			t.Fatalf("agent HOME/runtime are not private")
		}
	}
	// Writable state is separate.
	var first string
	for c := range cwds {
		if first == "" {
			first = c
			if err := os.WriteFile(filepath.Join(c, "note"), []byte("a"), 0o600); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if _, err := os.Stat(filepath.Join(c, "note")); err == nil {
			t.Fatal("workspaces share writable state")
		}
	}
}

func TestEngineLaunchRetryReplaysOutcomeAndConflicts(t *testing.T) {
	e := newEngineEnv(t, nil)
	body := `{"launch_id":"launch-r1","context":{"workstream_id":"ws1"},` + workerRuntime + `}`
	code, first := e.do("POST", "/sessions", body)
	if code != 200 || first["replayed"] == true {
		t.Fatalf("first: %d %v", code, first)
	}
	code, again := e.do("POST", "/sessions", body)
	if code != 200 || again["id"] != first["id"] || again["replayed"] != true {
		t.Fatalf("retry: %d %v", code, again)
	}
	changed := `{"launch_id":"launch-r1","context":{"workstream_id":"ws2"},` + workerRuntime + `}`
	if code, v := e.do("POST", "/sessions", changed); code != 409 || v["code"] != "launch_conflict" {
		t.Fatalf("changed input: %d %v", code, v)
	}
	id := first["id"].(string)
	if code, _ := e.do("DELETE", "/sessions/"+id, ""); code != 204 {
		t.Fatalf("close: %d", code)
	}
	// After closure a retry returns that session and its outcome, not a fresh launch.
	engineWait(t, func() bool {
		en, _ := e.l.launches.Get("agent:ops/a", "launch-r1")
		return en.State == ledger.LaunchClosed
	})
	code, closed := e.do("POST", "/sessions", body)
	if code != 200 || closed["id"] != id || closed["closed"] != true || closed["launch_state"] != "closed" {
		t.Fatalf("retry after close: %d %v", code, closed)
	}
	// The seat route: every launch is a new instance, also of a continuity seat.
	_, a := e.do("POST", "/seats/designer/sessions", `{"launch_id":"launch-c1"}`)
	_, b := e.do("POST", "/seats/designer/sessions", `{"launch_id":"launch-c2"}`)
	if a["id"] == nil || a["id"] == b["id"] {
		t.Fatalf("continuity seat launches: %v %v", a, b)
	}
	// The owner's open of a continuity seat still resumes its preferred session (Chat Agent "Resume").
	o1, _ := e.h.OpenSession(context.Background(), "designer")
	o2, _ := e.h.OpenSession(context.Background(), "designer")
	if o1.ID != o2.ID {
		t.Fatalf("owner resume opened two sessions")
	}
}

func engineWait(t *testing.T, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if ok() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("condition not met in time")
}

// A crash after the ledger reserved the launch but before the session existed: the retry creates
// it under the reserved id, once.
func TestEngineReservedLaunchCompletesOnRetry(t *testing.T) {
	e := newEngineEnv(t, nil)
	body := `{"launch_id":"launch-crash",` + workerRuntime + `}`
	var b openBody
	if err := json.Unmarshal([]byte(body), &b); err != nil {
		t.Fatal(err)
	}
	fp, _ := requestFingerprint(b)
	en, _, err := e.l.launches.Reserve("agent:ops/a", "launch-crash", fp, "worker", func() string { return "worker.reserved1" })
	if err != nil {
		t.Fatal(err)
	}
	code, rc := e.do("POST", "/sessions", body)
	if code != 200 || rc["id"] != en.Session {
		t.Fatalf("retry after crash: %d %v", code, rc)
	}
	code, rc = e.do("POST", "/sessions", body)
	if code != 200 || rc["id"] != en.Session || rc["replayed"] != true {
		t.Fatalf("second retry: %d %v", code, rc)
	}
}

func TestEnginePrepareThenStart(t *testing.T) {
	e := newEngineEnv(t, nil)
	code, rc := e.do("POST", "/sessions", `{"launch_id":"launch-p1","start":false,`+workerRuntime+`}`)
	if code != 200 || rc["prepared"] != true || rc["process_alive"] == true || rc["launch_state"] != "prepared" {
		t.Fatalf("prepare: %d %v", code, rc)
	}
	id := rc["id"].(string)
	time.Sleep(200 * time.Millisecond)
	if st, _ := e.h.Status(id); st.PID != 0 {
		t.Fatal("a prepared session started on its own")
	}
	if code, v := e.do("POST", "/sessions/"+id+"/send", `{"text":"hello"}`); code != 409 || v["code"] != "prepared" {
		t.Fatalf("send before start: %d %v", code, v)
	}
	if code, v := e.do("POST", "/sessions/"+id+"/start", ``); code != 200 || v["process_alive"] != true {
		t.Fatalf("start: %d %v", code, v)
	}
	engineWait(t, func() bool {
		en, _ := e.l.launches.Get("agent:ops/a", "launch-p1")
		return en.State == ledger.LaunchStarted
	})
}

func TestEngineTurnStatesAndReconcile(t *testing.T) {
	e := newEngineEnv(t, nil)
	_, rc := e.do("POST", "/sessions", `{`+workerRuntime+`}`)
	id := rc["id"].(string)
	e.pid(id)
	code, v := e.do("POST", "/sessions/"+id+"/send", `{"text":"hello","client_request_id":"req-1"}`)
	if code != 202 || v["turn_id"] != "req-1" {
		t.Fatalf("send: %d %v", code, v)
	}
	engineWait(t, func() bool { tr, _ := e.h.TurnStatus(id, "req-1"); return tr.State == ledger.TurnCompleted })
	if code, v := e.do("POST", "/sessions/"+id+"/send", `{"text":"hello","client_request_id":"req-1"}`); code != 202 || v["duplicate"] != true || v["turn_state"] != "completed" {
		t.Fatalf("duplicate: %d %v", code, v)
	}
	if code, v := e.do("POST", "/sessions/"+id+"/send", `{"text":"other","client_request_id":"req-1"}`); code != 409 || v["code"] != "turn_conflict" {
		t.Fatalf("changed input: %d %v", code, v)
	}
	// The agent dies mid-turn: whether the turn ran is unknown, and nothing replays it.
	if code, v := e.do("POST", "/sessions/"+id+"/send", `{"text":"die-midturn","client_request_id":"req-2"}`); code != 202 {
		t.Fatalf("send 2: %d %v", code, v)
	}
	engineWait(t, func() bool { tr, _ := e.h.TurnStatus(id, "req-2"); return tr.State == ledger.TurnUncertain })
	if code, v := e.do("GET", "/sessions/"+id+"/turns", ``); code != 200 || len(v["open"].([]any)) != 1 {
		t.Fatalf("open turns: %d %v", code, v)
	}
	if code, v := e.do("POST", "/sessions/"+id+"/turns/req-2/reconcile", `{"outcome":"not_run"}`); code != 200 || v["State"] == "uncertain" && v["state"] == "uncertain" {
		t.Fatalf("reconcile: %d %v", code, v)
	}
	if tr, _ := e.h.TurnStatus(id, "req-2"); tr.State != ledger.TurnFailed || tr.Resolution != "not_run" {
		t.Fatalf("after reconcile: %+v", tr)
	}
	if code, _ := e.do("POST", "/sessions/"+id+"/turns/req-2/reconcile", `{"outcome":"completed"}`); code != 409 {
		t.Fatalf("second reconcile: %d", code)
	}
}

func TestEngineInterruptTargetsOneRunAndIncarnation(t *testing.T) {
	e := newEngineEnv(t, nil)
	_, rc := e.do("POST", "/sessions", `{`+workerRuntime+`}`)
	id := rc["id"].(string)
	e.pid(id)
	if code, v := e.do("POST", "/sessions/"+id+"/send", `{"text":"long","client_request_id":"l1"}`); code != 202 {
		t.Fatalf("send: %d %v", code, v)
	}
	engineWait(t, func() bool { st, _ := e.h.Status(id); return st.ActiveRun != "" })
	if code, v := e.do("POST", "/sessions/"+id+"/interrupt", `{"run_id":"not-this-one"}`); code != 409 || v["code"] != "no_active_run" {
		t.Fatalf("wrong run: %d %v", code, v)
	}
	st, _ := e.h.Status(id)
	if code, v := e.do("POST", "/sessions/"+id+"/interrupt", `{"run_id":"`+st.ActiveRun+`"}`); code != 200 || v["queue_paused"] != true {
		t.Fatalf("interrupt: %d %v", code, v)
	}
	engineWait(t, func() bool { tr, _ := e.h.TurnStatus(id, "l1"); return tr.State == ledger.TurnCancelled })
	stale := time.Now().Add(-time.Hour).UTC().Format(time.RFC3339Nano)
	if code, v := e.do("POST", "/sessions/"+id+"/restart", `{"expected_incarnation":"`+stale+`"}`); code != 409 || v["code"] != "incarnation_mismatch" {
		t.Fatalf("stale restart: %d %v", code, v)
	}
	cur, _ := e.h.Status(id)
	inc := cur.Incarnation.Format(time.RFC3339Nano)
	if code, v := e.do("POST", "/sessions/"+id+"/restart", `{"expected_incarnation":"`+inc+`"}`); code != 200 || v["context"] != "native_resume" {
		t.Fatalf("restart: %d %v", code, v)
	}
	if after, _ := e.h.Status(id); !after.Incarnation.After(cur.Incarnation) {
		t.Fatal("restart did not record a new incarnation")
	}
}

func TestEngineCheckpointRebootAndSuccessorHandoff(t *testing.T) {
	e := newEngineEnv(t, nil)
	pred := `"predecessor":{"session":"old.1","host":"worker-2","harness":"codex","native_ref":"codex-xyz","transcript":"tr:1"},"handoff":"decided A; open: B"`
	code, rc := e.do("POST", "/sessions", `{`+workerRuntime+`,`+pred+`}`)
	if code != 200 || rc["handoff"] != "pending" {
		t.Fatalf("successor: %d %v", code, rc)
	}
	id := rc["id"].(string)
	e.pid(id)
	if p, _ := rc["predecessor"].(map[string]any); p["native_ref"] != "codex-xyz" {
		t.Fatalf("predecessor reference: %v", rc["predecessor"])
	}
	if st, _ := e.h.Status(id); st.NativeRef == "codex-xyz" {
		t.Fatal("an incompatible native id was fed to the successor")
	}
	if code, _ := e.do("POST", "/sessions/"+id+"/send", `{"text":"go","client_request_id":"g1"}`); code != 202 {
		t.Fatal("send")
	}
	engineWait(t, func() bool { st, _ := e.h.Status(id); return st.HandoffAckAt != nil })
	code, ck := e.do("POST", "/sessions/"+id+"/checkpoint", `{"handoff":"state after go"}`)
	cp, _ := ck["checkpoint"].(map[string]any)
	if code != 200 || cp["id"] == nil || cp["native_ref"] == "" || !strings.Contains(fmt.Sprint(cp["captured"]), "journal_position") {
		t.Fatalf("checkpoint: %d %v", code, ck)
	}
	before, _ := e.h.Status(id)
	code, rb := e.do("POST", "/sessions/"+id+"/reboot", `{"checkpoint":"`+cp["id"].(string)+`"}`)
	if code != 200 || rb["context"] != "fresh" {
		t.Fatalf("reboot: %d %v", code, rb)
	}
	after, _ := e.h.Status(id)
	if !after.Incarnation.After(before.Incarnation) || after.PendingHandoff != "state after go" || after.Workspace.Work != before.Workspace.Work || after.PreviousNative == "" {
		t.Fatalf("reboot kept: %+v", after.Record)
	}
}

func TestEngineAdmissionIsExplicitAndConfigured(t *testing.T) {
	e := newEngineEnv(t, func(c *Config) { c.Admission.MaxLiveProcesses = 1 })
	if code, rc := e.do("POST", "/sessions", `{`+workerRuntime+`}`); code != 200 {
		t.Fatalf("first: %d %v", code, rc)
	} else {
		e.pid(rc["id"].(string))
	}
	code, v := e.do("POST", "/sessions", `{`+workerRuntime+`}`)
	if code != 429 || v["code"] != "admission_refused" || !strings.Contains(fmt.Sprint(v["message"]), "max_live_processes") {
		t.Fatalf("refusal: %d %v", code, v)
	}
	// Without a configured limit idle sessions never refuse (TestEngineSeatlessLaunchesAreIndependentAndIsolated).
}

func TestEngineCapabilitiesAreExplicit(t *testing.T) {
	e := newEngineEnv(t, nil)
	_, rc := e.do("POST", "/sessions", `{`+workerRuntime+`}`)
	code, v := e.do("GET", "/sessions/"+rc["id"].(string)+"/capabilities", ``)
	c, _ := v["controls"].(map[string]any)
	if code != 200 || !strings.HasPrefix(fmt.Sprint(c["resize"]), "unsupported:") || c["checkpoint"] != "supported" {
		t.Fatalf("capabilities: %d %v", code, v)
	}
	if code, _ := e.do("POST", "/sessions/"+rc["id"].(string)+"/send", `{"text":"x","mode":"teleport"}`); code != 400 {
		t.Fatalf("unknown mode: %d", code)
	}
}

// Recovery after a host restart: a failed shim dial with the shim alive is "unreachable" (nothing
// restarts it, evidence is kept); takeover verifies and ends exactly that process; a confirmed
// loss is "lost" with its turn uncertain, restored only on request.
func TestEngineRecoveryEvidenceAndTakeover(t *testing.T) {
	boot, root, shims := t.TempDir(), t.TempDir(), sockdir.New(t)
	writeSeat(t, boot, "skills", "concurrent")
	first := startHost(t, boot, root, shims)
	st, err := first.h.OpenSession(context.Background(), "skills")
	if err != nil {
		t.Fatal(err)
	}
	engineWait(t, func() bool { s, _ := first.h.Status(st.ID); return s.PID != 0 })
	shim := first.h.session(st.ID).record().Shim
	if shim == nil || shim.PID == 0 {
		t.Fatalf("shim pid not recorded: %+v", shim)
	}
	first.restart()
	// The socket disappears while the shim keeps running: the next host cannot reach it.
	if err := os.Remove(shim.Socket); err != nil {
		t.Fatal(err)
	}
	// A record from before pids were recorded: the host must find the live shim by its socket
	// argument, never declare it lost.
	dropShimPID(t, filepath.Join(root, "data", "sessions.json"))
	second := startHost(t, boot, root, shims)
	rec := second.h.session(st.ID).record()
	if rec.Recovery == nil || rec.Recovery.State != "unreachable" || !rec.Recovery.ProcessAlive || rec.Shim == nil || rec.Recovery.PID != shim.PID {
		t.Fatalf("recovery: %+v", rec.Recovery)
	}
	if _, err := second.h.Start(st.ID); err == nil || !strings.Contains(err.Error(), "recovery") {
		t.Fatalf("start while unreachable: %v", err)
	}
	if _, err := second.h.Recover(st.ID, "restore"); err == nil {
		t.Fatal("restore of an unreachable process must be refused")
	}
	if _, err := second.h.Recover(st.ID, "takeover"); err != nil {
		t.Fatal(err)
	}
	engineWait(t, func() bool { return syscall.Kill(shim.PID, 0) != nil })
	if _, err := second.h.Start(st.ID); err != nil {
		t.Fatalf("start after takeover: %v", err)
	}
	prev := second.h.session(st.ID).record().Shim
	second.stop()
	engineWait(t, func() bool { a, _ := processAlive(prev.PID, prev.Socket); return !a })

	// Confirmed loss: the shim is killed while no host runs.
	third := startHost(t, boot, root, shims)
	if _, err := third.h.Start(st.ID); err != nil {
		t.Fatal(err)
	}
	engineWait(t, func() bool { s, _ := third.h.Status(st.ID); return s.PID != 0 })
	ref := third.h.session(st.ID).record().Shim
	third.restart()
	_ = syscall.Kill(-ref.PID, syscall.SIGKILL)
	_ = syscall.Kill(ref.PID, syscall.SIGKILL)
	engineWait(t, func() bool { a, _ := processAlive(ref.PID, ref.Socket); return !a })
	fourth := startHost(t, boot, root, shims)
	defer fourth.stop()
	rec = fourth.h.session(st.ID).record()
	if rec.Recovery == nil || rec.Recovery.State != "lost" || rec.Shim != nil || rec.Recovery.Shim == nil {
		t.Fatalf("loss: %+v", rec.Recovery)
	}
	if _, err := fourth.h.Recover(st.ID, "restore"); err != nil {
		t.Fatal(err)
	}
	if s, _ := fourth.h.Status(st.ID); s.PID == 0 {
		t.Fatal("restore did not start the session")
	}
}

func TestEngineSeatWorkspacesPrivate(t *testing.T) {
	e := newEngineEnv(t, func(c *Config) {
		c.SeatWorkspaces = SeatWorkspacesPrivate
		c.SeatWorkspaceExclude = []string{"*.lock"}
	})
	_, a := e.do("POST", "/seats/skills/sessions", `{"launch_id":"launch-s1"}`)
	_, b := e.do("POST", "/seats/skills/sessions", `{"launch_id":"launch-s2"}`)
	if a["cwd"] == b["cwd"] || a["cwd"] == "" {
		t.Fatalf("seat sessions share a cwd: %v %v", a["cwd"], b["cwd"])
	}
	cwd := a["cwd"].(string)
	if _, err := os.Stat(filepath.Join(cwd, "launch.json")); err != nil {
		t.Fatal("the private copy lacks the boot material")
	}
	if _, err := os.Stat(filepath.Join(cwd, "seat.lock")); err == nil {
		t.Fatal("an excluded file was copied")
	}
	if ws, _ := a["workspace"].(map[string]any); ws["mode"] != "prepared" || ws["source_digest"] == "" {
		t.Fatalf("workspace: %v", a["workspace"])
	}
}

// unlockWorkspaces lets the test's TempDir cleanup remove workspace roots (0500 by design).
func unlockWorkspaces(root string) {
	_ = filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err == nil && d.IsDir() {
			_ = os.Chmod(p, 0o700)
		}
		return nil
	})
}

// Remote staging: a tar file set uploaded to the target host, digest-verified, immutable, then
// planted read-only in a launch.
func TestEngineStagedResourcesReachTheWorkspace(t *testing.T) {
	e := newEngineEnv(t, nil)
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	body := []byte("do the thing")
	_ = tw.WriteHeader(&tar.Header{Name: "task.md", Mode: 0o644, Size: int64(len(body))})
	_, _ = tw.Write(body)
	_ = tw.Close()
	sum := sha256.Sum256(buf.Bytes())
	digest := "sha256:" + hex.EncodeToString(sum[:])
	req, _ := http.NewRequest("POST", e.srv.URL+"/staging?digest="+digest, bytes.NewReader(buf.Bytes()))
	req.Header.Set("X-Test-Principal", "agent:ops/a")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var st map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&st)
	resp.Body.Close()
	if resp.StatusCode/100 != 2 || st["ref"] == nil {
		t.Fatalf("staging: %d %v", resp.StatusCode, st)
	}
	code, rc := e.do("POST", "/sessions", `{`+workerRuntime+`,"workspace":{"mode":"new","resources":[{"name":"assignment","staging":"`+st["ref"].(string)+`"}]}}`)
	if code != 200 {
		t.Fatalf("launch: %d %v", code, rc)
	}
	ws := rc["workspace"].(map[string]any)
	got, err := os.ReadFile(filepath.Join(ws["resources"].(string), "assignment", "task.md"))
	if err != nil || string(got) != "do the thing" || ws["resources_digest"] == "" {
		t.Fatalf("planted resource: %q %v %v", got, err, ws)
	}
	bad, _ := http.NewRequest("POST", e.srv.URL+"/staging?digest=sha256:"+strings.Repeat("0", 64), bytes.NewReader(buf.Bytes()))
	if r, _ := http.DefaultClient.Do(bad); r == nil || r.StatusCode != 422 {
		t.Fatalf("digest mismatch accepted")
	}
}

// A first turn read from the prepared workspace reaches the agent verbatim, once, under the
// launch id; a retried launch does not deliver it again.
func TestEngineFirstTurnFromPreparedFile(t *testing.T) {
	e := newEngineEnv(t, nil)
	src := t.TempDir()
	if err := os.MkdirAll(filepath.Join(src, "docs"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(src, "docs", "task.md"), []byte("hello from the task"), 0o400); err != nil {
		t.Fatal(err)
	}
	body := `{"launch_id":"launch-ft1",` + workerRuntime + `,"workspace":{"mode":"prepared","source":"` + src + `"},"first_turn":{"file":"docs/task.md"}}`
	code, rc := e.do("POST", "/sessions", body)
	if code != 200 {
		t.Fatalf("launch: %d %v", code, rc)
	}
	id := rc["id"].(string)
	engineWait(t, func() bool { tr, _ := e.h.TurnStatus(id, "launch-ft1"); return tr.State == ledger.TurnCompleted })
	code, again := e.do("POST", "/sessions", body)
	ft, _ := again["first_turn"].(map[string]any)
	if code != 200 || again["replayed"] != true || ft["turn_id"] != "launch-ft1" || ft["state"] != "completed" {
		t.Fatalf("replay: %d %v", code, again)
	}
	if tr, _ := e.h.TurnStatus(id, "launch-ft1"); tr.Attempts != 1 {
		t.Fatalf("first turn admitted %d times", tr.Attempts)
	}
	for name, bad := range map[string]string{
		"escape": `{"first_turn":{"file":"../x"},` + workerRuntime + `}`,
		"both":   `{"first_turn":{"file":"a","text":"b"},` + workerRuntime + `}`,
	} {
		if code, _ := e.do("POST", "/sessions", bad); code != 400 {
			t.Errorf("%s: %d", name, code)
		}
	}
}

func dropShimPID(t *testing.T, path string) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var recs []map[string]any
	if err := json.Unmarshal(b, &recs); err != nil {
		t.Fatal(err)
	}
	for _, r := range recs {
		if sh, ok := r["shim"].(map[string]any); ok {
			delete(sh, "pid")
		}
	}
	b, _ = json.Marshal(recs)
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

// F2: a first turn that cannot be resolved fails the launch before any agent process starts.
func TestEngineMissingFirstTurnFileFailsBeforeStart(t *testing.T) {
	e := newEngineEnv(t, nil)
	src := t.TempDir()
	code, v := e.do("POST", "/sessions", `{"launch_id":"launch-ft-missing",`+workerRuntime+`,"workspace":{"mode":"prepared","source":"`+src+`"},"first_turn":{"file":"docs/task.md"}}`)
	if code != 422 || v["code"] != "first_turn_unavailable" || v["launch_state"] != "failed" {
		t.Fatalf("missing file: %d %v", code, v)
	}
	st, err := e.h.Status(v["session"].(string))
	if err != nil || st.StartedAt != nil || st.Incarnation.IsZero() == false || !st.Archived {
		t.Fatalf("the agent ran or the session stayed open: %+v %v", st, err)
	}
	// The archive's Closed event (delivered asynchronously) must not turn the failure into "closed".
	time.Sleep(300 * time.Millisecond)
	if en, ok := e.l.launches.Get("agent:ops/a", "launch-ft-missing"); !ok || en.State != ledger.LaunchFailed {
		t.Fatalf("launch outcome after the archive: %+v (found %v), want failed", en, ok)
	}
	if code, v := e.do("POST", "/sessions", `{"launch_id":"launch-ft-missing",`+workerRuntime+`,"workspace":{"mode":"prepared","source":"`+src+`"},"first_turn":{"file":"docs/task.md"}}`); v["launch_state"] != "failed" {
		t.Fatalf("a retried failed launch replays %d %v, want launch_state failed", code, v)
	}
}

// F3: a crash after the workspace was prepared but before the session record was persisted
// completes on the retry under the reserved id.
func TestEngineInterruptedLaunchRebuildsItsWorkspace(t *testing.T) {
	e := newEngineEnv(t, nil)
	body := `{"launch_id":"launch-crash2",` + workerRuntime + `}`
	var b openBody
	_ = json.Unmarshal([]byte(body), &b)
	fp, _ := requestFingerprint(b)
	en, _, err := e.l.launches.Reserve("agent:ops/a", "launch-crash2", fp, "worker", func() string { return "worker.reserved2" })
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.h.prepareWorkspace(en.Session, "claude", workspace.Request{Mode: workspace.ModeNew}); err != nil {
		t.Fatal(err)
	}
	code, rc := e.do("POST", "/sessions", body)
	if code != 200 || rc["id"] != en.Session || rc["launch_state"] == "failed" {
		t.Fatalf("retry after a crash mid-preparation: %d %v", code, rc)
	}
}

// F1: refusals on the Ops send route are explicit 409s with the turn id, never a 500.
func TestEngineSeatSendRefusalsAreExplicit(t *testing.T) {
	e := newEngineEnv(t, nil)
	_, rc := e.do("POST", "/seats/skills/sessions", `{"launch_id":"launch-sr1"}`)
	id := rc["id"].(string)
	e.pid(id)
	s := e.h.session(id)
	s.update(func(r *Record) { r.Recovery = &Recovery{State: "unreachable", CheckedAt: time.Now()} })
	if _, err := e.h.Stop(id); err != nil {
		t.Fatal(err)
	}
	code, v := e.do("POST", "/seats/skills/send", `{"session":"`+id+`","text":"hi","queue":false,"client_request_id":"sr-1"}`)
	if code != 409 || v["code"] != "recovery_required" || v["turn_id"] != "sr-1" {
		t.Fatalf("send to an unreachable session: %d %v", code, v)
	}
}
