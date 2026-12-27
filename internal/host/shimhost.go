package host

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"

	"github.com/hollis-skunkworks/tether/internal/acp"
	"github.com/hollis-skunkworks/tether/internal/lifecycle"
	"github.com/hollis-skunkworks/tether/internal/seats"
)

// maxSocketPath is the longest unix socket path bind accepts (sun_path less its NUL).
var maxSocketPath = map[bool]int{true: 103, false: 107}[runtime.GOOS == "darwin"]

// Agents that outlive the host. With Config.Shim set, each agent runs under a shim (package
// shim): the host speaks ACP to it over a unix socket, and on shutdown it lets go instead of
// stopping it (Host.BeginShutdown, then Shutdown). The next host reattaches (SetService):
// it reads the agent's output from where the last one stopped, and a turn that was in flight
// is published as a run of its own when its reply arrives.

// ShimRef is where an agent's shim is.
type ShimRef struct {
	Socket  string `json:"socket"`
	Journal string `json:"journal"`
	// Offset is how far into the journal the host has read and kept.
	Offset int64 `json:"offset"`
	// PID is the shim process (recovery evidence: a failed dial alone never proves it is gone).
	PID int `json:"pid,omitempty"`
}

func (h *Host) shimDir() string {
	if h.cfg.ShimDir != "" {
		return h.cfg.ShimDir
	}
	return filepath.Join(h.cfg.Root, "shims")
}

// spawnShim starts the agent under a shim and connects to it.
func (s *session) spawnShim(rec Record, workdir string, cmd, env []string, logf *os.File, logPath string) (*acp.Conn, error) {
	dir := s.h.shimDir()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	sock := filepath.Join(dir, rec.ID+".sock")
	if len(sock) > maxSocketPath {
		return nil, fmt.Errorf("%w: the shim socket path is %d bytes and unix sockets allow %d; use a shorter shim_dir or label", ErrInvalid, len(sock), maxSocketPath)
	}
	journal := filepath.Join(dir, rec.ID+".journal")
	args := append([]string{}, s.h.cfg.ShimLauncher...)
	args = append(args, s.h.cfg.Shim...)
	args = append(args, "-socket", sock, "-journal", journal, "-log", logPath, "-log-max-bytes", strconv.FormatInt(s.h.cfg.LogMaxBytes, 10), "-log-backups", strconv.Itoa(s.h.cfg.LogBackups), "--")
	args = append(args, cmd...)
	x := exec.Command(args[0], args[1:]...)
	x.Dir, x.Env, x.Stdout, x.Stderr = workdir, env, logf, logf
	x.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := x.Start(); err != nil {
		return nil, fmt.Errorf("start shim: %w", err)
	}
	go func() { _ = x.Wait() }() // reaped if it is ours; a launcher hands it on
	var c *acp.Conn
	var err error
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if _, serr := os.Stat(sock); serr == nil {
			if c, err = acp.Dial(sock, 0, nil, nil, nil); err == nil {
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	if c == nil {
		_ = x.Process.Kill()
		if err == nil {
			err = errors.New("no socket within 15s; see the session log")
		}
		return nil, fmt.Errorf("the shim did not come up: %w", err)
	}
	pid := 0
	if len(s.h.cfg.ShimLauncher) == 0 {
		pid = x.Process.Pid
	} else {
		pid = shimPIDFor(sock) // a launcher (systemd-run --scope) execs the shim in place, or forks it
	}
	s.mu.Lock()
	s.rec.Shim = &ShimRef{Socket: sock, Journal: journal, PID: pid}
	s.rec.Recovery = nil
	s.mu.Unlock()
	return c, nil
}

// reattach connects to an agent that outlived the previous host. A turn that was in flight
// is published as a run when the agent's reply comes.
func (s *session) reattach() {
	s.mu.Lock()
	rec := s.rec
	s.mu.Unlock()
	if rec.Shim == nil || rec.Archived {
		return
	}
	seat, _ := s.h.seatFor(rec)
	var c *acp.Conn
	ready := make(chan struct{})
	onLine := func(m *acp.Message, raw []byte) { <-ready; s.handle(c)(m, raw) }
	onOrphan := func(m *acp.Message, raw []byte) { <-ready; s.orphanResponse(c, seat, m, raw) }
	c, err := acp.Dial(rec.Shim.Socket, rec.Shim.Offset, onLine, onOrphan, nil)
	if err != nil {
		s.recordLoss(rec, err)
		return
	}
	// A record from a host before shim pids were kept has none: look it up now from the socket (the
	// same verified lookup recovery uses), so the record names its shim from here on.
	backfill := 0
	if rec.Shim.PID == 0 {
		backfill = shimPIDFor(rec.Shim.Socket)
	}
	var t *turn
	s.mu.Lock()
	if backfill > 0 && s.rec.Shim != nil && s.rec.Shim.PID == 0 {
		s.rec.Shim.PID = backfill
	}
	now := time.Now()
	if s.rec.Recovery != nil {
		s.rec.Recovery.ResolvedAt, s.rec.Recovery.Resolution = now.UTC(), "reattached"
	}
	s.conn, s.seat, s.agentInfo = c, seat, rec.AgentInfo
	s.mcpToken, s.mcpTools = rec.MCPToken, s.reattachGrant(rec, seat)
	s.startedAt, s.lastEvent = now, now
	if !rec.Incarnation.IsZero() {
		s.startedAt = rec.Incarnation // the same agent run: a reattach is not a new incarnation
	} else {
		s.rec.Incarnation = now
	}
	if rec.ActivePrompt != 0 && rec.ConversationID != "" && s.h.svc != nil {
		// Keep the run id the turn was dispatched under (launch view active_run, steer message_id,
		// interrupt by run). The chat service names the observed run itself.
		runID := rec.ActiveRun
		if runID == "" { // a record from before active_run was kept
			runID = "run_reattached_" + newToken()[:16]
		}
		t = newTurn(s, c, rec.NativeRef, runID, profileFor(seat.ACP.Adapter).Provider, seat.Model)
		t.turnID, t.acked = rec.ActiveTurn, true
		t.prevCost = s.lastCost
		s.cur = t
	}
	s.mu.Unlock()
	go func() { <-c.Done(); s.exited(c) }()
	close(ready)
	if backfill > 0 {
		_ = s.h.persist()
	}
	s.h.log.Info("reattached to an agent that outlived the restart", "session", rec.ID, "pid", c.PID(), "turn_in_flight", t != nil)
	s.h.cfg.Lifecycle.Emit(s.event(lifecycle.Reattached, "", nil))
	if t != nil {
		meta, _ := json.Marshal(map[string]any{"auto": "The rest of a reply the agent finished while the seat host restarted"})
		go func() {
			if err := s.h.svc.Observe(context.Background(), rec.ConversationID, chat.Turn{Meta: meta}, t); err != nil {
				s.h.log.Warn("could not publish the turn in flight", "session", rec.ID, "err", err)
				t.fail(err)
			}
		}()
	}
}

// orphanResponse is a response to a request the previous host sent: the turn in flight ends.
func (s *session) orphanResponse(c *acp.Conn, seat seats.Seat, m *acp.Message, raw []byte) {
	s.mu.Lock()
	t, want := s.cur, s.rec.ActivePrompt
	s.mu.Unlock()
	if t == nil || want == 0 || string(m.ID) != strconv.FormatInt(want, 10) {
		return
	}
	t.finishWith(acp.Response{Msg: m, Raw: raw})
	s.turnDone(t, c, seat)
}

// detach lets go of an agent under a shim, keeping where its output was read to. It reports
// whether it did (false: the agent is a child, or not running, and is stopped instead).
func (s *session) detach() bool {
	s.mu.Lock()
	c := s.conn
	s.mu.Unlock()
	if c == nil || !c.Shimmed() {
		return false
	}
	c.Detach()
	s.mu.Lock()
	if s.rec.Shim != nil {
		s.rec.Shim.Offset = c.Offset()
	}
	s.mu.Unlock()
	_ = s.h.persist()
	return true
}

// reattachGrant is the Surface tool grant of an agent that outlived a restart. The persisted grant
// only keeps it let in; when the seat's current grant differs (this host gained tools, or the
// seat's launch.json changed) the current one applies and the agent is told once in its next
// prompt, like a resumed session whose grant changed. An agent that cached its tool list may need
// a restart to see a new tool.
func (s *session) reattachGrant(rec Record, seat seats.Seat) seatsTools {
	if rec.MCPToken == "" {
		return seatsTools(rec.MCPTools)
	}
	now := allowedTools(seat)
	if d := now.digest(); rec.SurfaceDigest != d {
		s.notice = true
		s.rec.SurfaceDigest = d
	}
	return now
}

// recordLoss keeps the evidence of an agent the host could not reattach to. A failed dial alone
// leaves execution unknown: when the shim process is (or may be) alive the session is
// "unreachable" and nothing restarts it until the caller recovers it explicitly. Only a confirmed
// process loss is "lost"; its turn in flight becomes uncertain (never replayed), and the session
// can be restored from durable state on request (a start, a turn or recover {action: restore}).
func (s *session) recordLoss(rec Record, dialErr error) {
	pid := rec.Shim.PID
	if pid == 0 {
		// A shim from before pids were recorded: find it by the socket it was started with.
		pid = shimPIDFor(rec.Shim.Socket)
	}
	alive, checked := processAlive(pid, rec.Shim.Socket)
	if pid == 0 {
		// No process names this socket. That is a confirmed loss only where /proc can be read.
		_, perr := os.Stat("/proc/self/cmdline")
		alive, checked = false, perr == nil
	}
	state := "lost"
	if alive || !checked {
		state = "unreachable"
	}
	ev := &Recovery{State: state, Shim: rec.Shim, ActivePrompt: rec.ActivePrompt, ActiveRun: rec.ActiveRun, PID: pid,
		ProcessAlive: alive, Error: dialErr.Error(), CheckedAt: time.Now().UTC()}
	s.h.log.Warn("could not reattach to the agent", "session", rec.ID, "recovery", state, "pid", pid, "err", dialErr)
	s.update(func(r *Record) {
		r.Recovery = ev
		if state == "lost" {
			// The process is gone: the live references are cleared, the evidence stays in Recovery.
			r.Shim, r.ActivePrompt, r.ActiveRun = nil, 0, ""
		}
	})
	if state != "lost" {
		// Execution is unknown: no exit is reported (a consumer such as the Ops close signal would
		// close the session on it). The session waits for the caller's recover.
		return
	}
	s.h.turnsUncertain(rec.ID, "the agent process was lost while the host was down")
	s.h.cfg.Lifecycle.Emit(s.event(lifecycle.Exited, lifecycle.ReasonSupervisor, func(e *lifecycle.Event) {
		e.LastStatus = "recovery lost: the agent process is gone (" + dialErr.Error() + ")"
	}))
}

// shimPIDFor finds the shim serving socket among this user's processes (Linux /proc). 0 if none.
func shimPIDFor(socket string) int {
	ents, err := os.ReadDir("/proc")
	if err != nil {
		return 0
	}
	for _, e := range ents {
		pid, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		b, err := os.ReadFile(filepath.Join("/proc", e.Name(), "cmdline"))
		if err != nil {
			continue
		}
		args := strings.Split(string(b), "\x00")
		for i, a := range args {
			if a == "-socket" && i+1 < len(args) && args[i+1] == socket {
				return pid
			}
		}
	}
	return 0
}
