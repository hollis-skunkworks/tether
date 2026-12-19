package terminalhost

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/hollis-skunkworks/tether/internal/shim"

	"github.com/hollis-skunkworks/tether/internal/sockdir"
)

const shimFixtureEnv = "TERMINALHOST_SHIM_FIXTURE"

// TestTerminalhostShimFixture runs the real shim when the host re-executes
// the test binary as its shim command.
func TestTerminalhostShimFixture(t *testing.T) {
	if os.Getenv(shimFixtureEnv) != "1" {
		return
	}
	for i, arg := range os.Args {
		if arg == "--" {
			os.Exit(shim.Main(os.Args[i+1:]))
		}
	}
}

var catProgram = []string{"/bin/sh", "-c", "pwd > where; exec cat"}

type engineFixture struct {
	t    *testing.T
	root string
	cfg  Config
	host *Host
}

func newEngine(t *testing.T, mutate func(*Config)) *engineFixture {
	t.Helper()
	root := sockdir.New(t) // the terminal sockets live under it; removed after the cleanup below
	cfg := Config{
		BootRoot: filepath.Join(root, "boot"),
		Root:     filepath.Join(root, "term"),
		Adapters: map[string][]string{"cat": catProgram},
		Shim:     []string{os.Args[0], "-test.run=^TestTerminalhostShimFixture$", "--"},
	}
	if mutate != nil {
		mutate(&cfg)
	}
	host, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	f := &engineFixture{t: t, root: root, cfg: cfg, host: host}
	t.Cleanup(func() {
		f.killAll()
	})
	return f
}

// killAll terminates every shim still running under the fixture's root.
func (f *engineFixture) killAll() {
	entries, _ := os.ReadDir(f.cfg.Root)
	for _, e := range entries {
		rec, err := f.host.load(e.Name())
		if err != nil || rec.ShimPID < 1 {
			continue
		}
		if alive, match := processMatches(rec.ShimPID, f.host.socketPath(rec.ID)); alive && match {
			_, _ = terminateVerified(rec.ShimPID, f.host.socketPath(rec.ID), 3*time.Second)
		}
	}
}

func (f *engineFixture) env() []string {
	return append(os.Environ(), shimFixtureEnv+"=1")
}

func (f *engineFixture) workspace(name string) string {
	f.t.Helper()
	dir := filepath.Join(f.root, "ws", name)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		f.t.Fatal(err)
	}
	return dir
}

func (f *engineFixture) launch(label string) Status {
	f.t.Helper()
	status, err := f.host.LaunchSpec(context.Background(), Spec{
		Label: label, Adapter: "cat", Dir: f.workspace(label), Env: f.env(), LaunchID: "launch-" + label,
	})
	if err != nil {
		f.t.Fatalf("launch %s: %v", label, err)
	}
	return status
}

func (f *engineFixture) waitState(id, state string) Status {
	f.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		status, err := f.host.Status(context.Background(), id)
		if err != nil {
			f.t.Fatal(err)
		}
		if status.State == state {
			return status
		}
		if time.Now().After(deadline) {
			f.t.Fatalf("session %s: state %s, want %s (%+v)", id, status.State, state, status.Evidence)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func (f *engineFixture) seat(name, launchJSON string) {
	f.t.Helper()
	dir := filepath.Join(f.cfg.BootRoot, name)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		f.t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "launch.json"), []byte(launchJSON), 0o600); err != nil {
		f.t.Fatal(err)
	}
}

func (f *engineFixture) editRecord(id string, edit func(*session)) {
	f.t.Helper()
	rec, err := f.host.load(id)
	if err != nil {
		f.t.Fatal(err)
	}
	edit(&rec)
	if err := f.host.save(rec); err != nil {
		f.t.Fatal(err)
	}
}

func TestLaunchSpecTwiceGivesTwoSessionsWithOwnDirs(t *testing.T) {
	f := newEngine(t, nil)
	a, b := f.launch("alpha"), f.launch("beta")
	if a.ID == b.ID {
		t.Fatalf("both launches returned session %s", a.ID)
	}
	for _, status := range []Status{a, b} {
		label := status.Label
		want := filepath.Join(f.root, "ws", label)
		if status.State != StateRunning || status.Seat != label || status.Workspace != want || status.LaunchID != "launch-"+label {
			t.Fatalf("launch %s: %+v", label, status)
		}
		if status.ShimPID < 1 || status.Socket != f.host.socketPath(status.ID) {
			t.Fatalf("launch %s did not record shim evidence: pid %d socket %q", label, status.ShimPID, status.Socket)
		}
		running := f.waitState(status.ID, StateRunning)
		if running.Evidence == nil || !running.Evidence.ProcessAlive || !running.Evidence.SocketPresent {
			t.Fatalf("running evidence: %+v", running.Evidence)
		}
		// The program ran in this session's own workspace.
		deadline := time.Now().Add(5 * time.Second)
		for {
			where, err := os.ReadFile(filepath.Join(want, "where"))
			if err == nil && strings.TrimSpace(string(where)) == want {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("session %s cwd: %q, %v", label, where, err)
			}
			time.Sleep(25 * time.Millisecond)
		}
	}
	// Input reaches the terminal and its echo is replayable from offset 0.
	n, err := f.host.Input(context.Background(), a.ID, []byte("hello-terminal\n"))
	if err != nil || n != len("hello-terminal\n") {
		t.Fatalf("input: %d, %v", n, err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		page, err := f.host.Events(a.ID, 0)
		if err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		for _, frame := range page.Events {
			out.Write(frame.Data)
		}
		if strings.Contains(out.String(), "hello-terminal") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("output never echoed input: %q", out.String())
		}
		time.Sleep(25 * time.Millisecond)
	}
	if _, err := f.host.LaunchSpec(context.Background(), Spec{Label: "Bad_Label", Adapter: "cat", Dir: f.workspace("x"), Env: f.env()}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("bad label: %v", err)
	}
	if _, err := f.host.LaunchSpec(context.Background(), Spec{Label: "rel", Adapter: "cat", Dir: "relative", Env: f.env()}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("relative dir: %v", err)
	}
}

func TestLaunchSpecPreassignedID(t *testing.T) {
	f := newEngine(t, nil)
	const id = "0123456789abcdef"
	dir, root := f.workspace("pinned"), filepath.Join(f.root, "ws")
	spec := Spec{
		ID: id, Label: "pinned", Adapter: "cat", Dir: dir, Workspace: root, Env: f.env(),
		LaunchID: "L1", Context: map[string]string{"workstream": "ws-1"},
	}
	status, err := f.host.LaunchSpec(context.Background(), spec)
	if err != nil {
		t.Fatal(err)
	}
	if status.ID != id || status.State != StateRunning || status.Dir != dir || status.Workspace != root || status.Context["workstream"] != "ws-1" {
		t.Fatalf("preassigned launch: %+v", status)
	}
	got := f.waitState(id, StateRunning)
	if got.Context["workstream"] != "ws-1" || got.LaunchID != "L1" {
		t.Fatalf("status lost record fields: %+v", got.session)
	}
	before, _ := os.ReadFile(filepath.Join(f.cfg.Root, id, "session.json"))
	// Reusing the id conflicts, starts nothing and leaves the record alone.
	_, err = f.host.LaunchSpec(context.Background(), spec)
	if !errors.Is(err, ErrExists) || !errors.Is(err, ErrConflict) {
		t.Fatalf("reused id: %v", err)
	}
	after, _ := os.ReadFile(filepath.Join(f.cfg.Root, id, "session.json"))
	entries, _ := os.ReadDir(f.cfg.Root)
	if !bytes.Equal(before, after) || len(entries) != 1 {
		t.Fatalf("reused id changed state: %d sessions", len(entries))
	}
	f.waitState(id, StateRunning)
	// The atomic Mkdir check also holds when the pre-check is bypassed.
	if _, err := f.host.spawn(context.Background(), session{ID: id}, dir, catProgram, f.env()); !errors.Is(err, ErrExists) {
		t.Fatalf("spawn over existing id: %v", err)
	}
	for _, bad := range []string{"0123456789ABCDEF", "0123", "../../../etc/x", "0123456789abcdeg"} {
		spec.ID = bad
		if _, err := f.host.LaunchSpec(context.Background(), spec); !errors.Is(err, ErrInvalid) {
			t.Fatalf("id %q: %v", bad, err)
		}
	}
}

func TestSeatLaunchIsNeverRefusedForExistingSessions(t *testing.T) {
	t.Setenv(shimFixtureEnv, "1")
	f := newEngine(t, nil)
	f.seat("one", `{"schema":"seat-launch/0","seat":"one","shape":"concurrent","max_sessions":1,"terminal":{"adapter":"cat"}}`)
	f.seat("cont", `{"schema":"seat-launch/0","seat":"cont","shape":"continuity","terminal":{"adapter":"cat"}}`)
	for _, seat := range []string{"one", "cont"} {
		first, err := f.host.launch(context.Background(), seat)
		if err != nil {
			t.Fatalf("%s first: %v", seat, err)
		}
		second, err := f.host.launch(context.Background(), seat)
		if err != nil {
			t.Fatalf("%s second: %v", seat, err)
		}
		if seat == "cont" {
			// The owner's open of a continuity seat resumes its running session (never a limit).
			if first.ID != second.ID {
				t.Fatalf("cont: the owner open did not resume %s", first.ID)
			}
			continue
		}
		if first.ID == second.ID {
			t.Fatalf("%s: second launch handed back session %s", seat, first.ID)
		}
		f.waitState(first.ID, StateRunning)
		f.waitState(second.ID, StateRunning)
	}
	// A per-session maintenance hold still refuses opens for its seat.
	first, err := f.host.launch(context.Background(), "one")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.host.SetHold(context.Background(), first.ID, true); err != nil {
		t.Fatal(err)
	}
	if _, err := f.host.launch(context.Background(), "one"); !errors.Is(err, ErrMaintenance) {
		t.Fatalf("held seat: %v", err)
	}
}

func TestMaxLiveRefusesWithAdmissionError(t *testing.T) {
	t.Setenv(shimFixtureEnv, "1")
	f := newEngine(t, func(cfg *Config) { cfg.MaxLive = 1 })
	first := f.launch("first")
	_, err := f.host.LaunchSpec(context.Background(), Spec{Label: "second", Adapter: "cat", Dir: f.workspace("second"), Env: f.env()})
	if !errors.Is(err, ErrAdmission) || !strings.Contains(err.Error(), "configured limit") || !strings.Contains(err.Error(), "(1 running)") {
		t.Fatalf("second launch: %v", err)
	}
	// Seat launches share the limit, and HTTP maps it to 429.
	f.seat("s", `{"schema":"seat-launch/0","seat":"s","shape":"concurrent","terminal":{"adapter":"cat"}}`)
	rr := httptest.NewRecorder()
	f.host.Handler().ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/terminal/seats/s/sessions", nil))
	var body map[string]string
	_ = json.Unmarshal(rr.Body.Bytes(), &body)
	if rr.Code != http.StatusTooManyRequests || body["code"] != "admission_refused" {
		t.Fatalf("http: %d %s", rr.Code, rr.Body)
	}
	// Only running processes count: an exited session frees the slot.
	if _, err := f.host.Stop(context.Background(), first.ID); err != nil {
		t.Fatal(err)
	}
	f.waitState(first.ID, StateExited)
	f.launch("third")
}

func TestStopLeavesExitedWithEvidence(t *testing.T) {
	f := newEngine(t, nil)
	// Ctrl-C reaches cat as SIGINT through the PTY, so it exits.
	interrupted := f.launch("interrupted")
	if _, err := f.host.Interrupt(context.Background(), interrupted.ID); err != nil {
		t.Fatal(err)
	}
	f.waitState(interrupted.ID, StateExited)

	status := f.launch("stopper")
	if _, err := f.host.Stop(context.Background(), status.ID); err != nil {
		t.Fatal(err)
	}
	exited := f.waitState(status.ID, StateExited)
	ev := exited.Evidence
	if ev == nil || ev.PID != status.ShimPID || ev.ProcessAlive || ev.SocketPresent || ev.CheckedAt.IsZero() || ev.LastSeen == nil || ev.ControlError == "" {
		t.Fatalf("exited evidence: %+v", ev)
	}
	if _, err := f.host.Input(context.Background(), status.ID, []byte("x")); !errors.Is(err, ErrConflict) {
		t.Fatalf("input after exit: %v", err)
	}
	if err := f.host.Takeover(context.Background(), status.ID); !errors.Is(err, ErrConflict) {
		t.Fatalf("takeover of an exited session: %v", err)
	}
}

func TestUnreachableShimIsTakenOver(t *testing.T) {
	f := newEngine(t, nil)
	status := f.launch("lost")
	if err := os.Remove(status.Socket); err != nil {
		t.Fatal(err)
	}
	unreachable, err := f.host.Status(context.Background(), status.ID)
	if err != nil {
		t.Fatal(err)
	}
	ev := unreachable.Evidence
	if unreachable.State != StateUnreachable || ev == nil || !ev.ProcessAlive || ev.SocketPresent || ev.PID != status.ShimPID {
		t.Fatalf("after socket loss: %s %+v", unreachable.State, ev)
	}
	if err := f.host.Takeover(context.Background(), status.ID); err != nil {
		t.Fatal(err)
	}
	exited := f.waitState(status.ID, StateExited)
	if exited.TakenOverAt == nil || exited.Evidence.ProcessAlive {
		t.Fatalf("after takeover: %+v %+v", exited.session, exited.Evidence)
	}
	if alive, _ := processMatches(status.ShimPID, status.Socket); alive {
		t.Fatalf("shim %d still alive after takeover", status.ShimPID)
	}
}

func TestTakeoverNeverSignalsAMismatchedPID(t *testing.T) {
	f := newEngine(t, nil)
	status := f.launch("victim")
	sleeper := exec.Command("sleep", "30")
	if err := sleeper.Start(); err != nil {
		t.Fatal(err)
	}
	sleeperDone := make(chan error, 1)
	go func() { sleeperDone <- sleeper.Wait() }()
	t.Cleanup(func() { _ = sleeper.Process.Kill() })
	if err := os.Remove(status.Socket); err != nil {
		t.Fatal(err)
	}
	f.editRecord(status.ID, func(rec *session) { rec.ShimPID = sleeper.Process.Pid })

	// The PID is held by another process, so the recorded shim is not ours.
	got, err := f.host.Status(context.Background(), status.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State == StateUnreachable || got.Evidence.ProcessAlive || !got.Evidence.PIDReused {
		t.Fatalf("mismatched pid status: %s %+v", got.State, got.Evidence)
	}
	if err := f.host.Takeover(context.Background(), status.ID); err == nil {
		t.Fatal("takeover accepted a mismatched pid")
	}
	// The signalling guard itself refuses, independent of the state check.
	signalled, err := terminateVerified(sleeper.Process.Pid, status.Socket, time.Second)
	if signalled || !errors.Is(err, ErrConflict) || !strings.Contains(err.Error(), "does not belong") {
		t.Fatalf("guard: signalled %v, %v", signalled, err)
	}
	select {
	case err := <-sleeperDone:
		t.Fatalf("sleep was signalled: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	if err := sleeper.Process.Signal(syscall.Signal(0)); err != nil {
		t.Fatalf("sleep is gone: %v", err)
	}
	if rec, _ := f.host.load(status.ID); rec.TakenOverAt != nil {
		t.Fatal("refused takeover recorded taken_over_at")
	}

	// With the true PID restored the real shim is taken over.
	f.editRecord(status.ID, func(rec *session) { rec.ShimPID = status.ShimPID })
	f.waitState(status.ID, StateUnreachable)
	if err := f.host.Takeover(context.Background(), status.ID); err != nil {
		t.Fatal(err)
	}
	f.waitState(status.ID, StateExited)
}

func TestCapabilitiesNameUnsupportedOperations(t *testing.T) {
	caps := Capabilities()
	for _, op := range []string{"inspect", "replay", "input", "interrupt", "resize", "hold", "stop", "terminate"} {
		if caps[op] != "supported" {
			t.Errorf("%s: %q", op, caps[op])
		}
	}
	for _, op := range []string{"turns", "queue", "steer", "nudge_receipt", "checkpoint_native", "resume_native", "restart", "reboot"} {
		reason, ok := strings.CutPrefix(caps[op], "unsupported: ")
		if !ok || strings.TrimSpace(reason) == "" {
			t.Errorf("%s: %q", op, caps[op])
		}
	}
	if len(caps) != 16 {
		t.Errorf("unexpected operations: %v", caps)
	}
}
