package host

// Session engine routes of the launch API (/launch/v1, scope tether.launch). See docs/launch-api.md.
//
//	POST   /sessions                          seat-less launch {launch_id?, runtime|seat, workspace?, ...} -> receipt
//	POST   /staging                           upload a tar file set (digest-verified, immutable) -> {ref, digest}
//	GET    /staging/{ref}
//	GET    /sessions/{id}/capabilities
//	POST   /sessions/{id}/start|wake|stop|restart|reboot|shutdown|terminate|interrupt|checkpoint|recover
//	POST   /sessions/{id}/close               {when: "idle", expected_incarnation?} -> closed | closing (deferred)
//	PUT    /sessions/{id}/hold                {hold}
//	POST   /sessions/{id}/send                {text, client_request_id?, mode?: now|queue|steer, fallback?: queue|interrupt}
//	POST   /sessions/{id}/nudge               {text, client_request_id?}  (queued input with a receipt)
//	GET    /sessions/{id}/checkpoints
//	GET    /sessions/{id}/turns[/{turn}]
//	POST   /sessions/{id}/turns/{turn}/reconcile {outcome: completed|not_run|retry}
//
// Control routes act only on sessions this principal launched, or holds a control grant on (403
// otherwise). Reads (view, capabilities, readiness, checkpoints, turns) need the same ownership or a
// grant (read or control) and answer 404 not_found otherwise, as for a session that does not exist.

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"

	"github.com/hollis-skunkworks/tether/internal/ledger"
	"github.com/hollis-skunkworks/tether/internal/seats"
	"github.com/hollis-skunkworks/tether/internal/workspace"
)

// Receipt is what a launch returns and GET /sessions/{id} shows: the launcher view plus the
// engine's facts. It carries no credential, shim path, native reference or retry key.
type Receipt struct {
	LauncherView
	Host           string            `json:"host"`
	Transport      string            `json:"transport"`
	Adapter        string            `json:"adapter,omitempty"`
	Model          string            `json:"model,omitempty"`
	Choice         *seats.Choice     `json:"choice,omitempty"` // the seat runtime chosen at launch (runtime_choices)
	Cwd            string            `json:"cwd,omitempty"`
	ConfigRevision string            `json:"config_revision,omitempty"`
	SnapshotDigest string            `json:"snapshot_digest,omitempty"`
	Workspace      *WorkspaceView    `json:"workspace,omitempty"`
	LaunchState    string            `json:"launch_state,omitempty"`
	LaunchError    string            `json:"launch_error,omitempty"`
	Incarnation    *time.Time        `json:"incarnation,omitempty"`
	Prepared       bool              `json:"prepared,omitempty"`
	Recovery       *RecoveryView     `json:"recovery,omitempty"`
	Predecessor    *Predecessor      `json:"predecessor,omitempty"`
	Handoff        string            `json:"handoff,omitempty"` // "pending" | "acknowledged"
	FirstTurn      *TurnRef          `json:"first_turn,omitempty"`
	Controls       map[string]string `json:"controls"`
}

// TurnRef is a turn's id and delivery state.
type TurnRef struct {
	TurnID string `json:"turn_id"`
	State  string `json:"state,omitempty"`
}

// WorkspaceView is the receipt's description of a private workspace (paths are the agent's own).
type WorkspaceView struct {
	Mode            string               `json:"mode"`
	Isolated        bool                 `json:"isolated"`
	SourceDigest    string               `json:"source_digest,omitempty"`
	ResourcesDigest string               `json:"resources_digest,omitempty"`
	Revision        string               `json:"revision,omitempty"`
	Protection      workspace.Protection `json:"protection"`
	Resources       string               `json:"resources,omitempty"`
}

// RecoveryView is the recovery evidence without host-internal paths.
type RecoveryView struct {
	State        string    `json:"state"`
	ProcessAlive bool      `json:"process_alive"`
	TurnInFlight bool      `json:"turn_in_flight"`
	Error        string    `json:"error,omitempty"`
	CheckedAt    time.Time `json:"checked_at"`
	Resolution   string    `json:"resolution,omitempty"`
}

func hostName() string { n, _ := os.Hostname(); return n }

func (l *Launcher) receipt(st Status, en ledger.Launch, replayed bool) Receipt {
	v := viewOf(st)
	v.Replayed = replayed
	rc := Receipt{LauncherView: v, Host: hostName(), Transport: "acp", LaunchState: string(en.State), LaunchError: en.Error,
		ConfigRevision: st.ConfigRevision, Predecessor: st.Predecessor, Prepared: st.HoldStart, Choice: st.Choice}
	if seat, ok := l.h.seatFor(st.Record); ok {
		rc.Adapter, rc.Model, rc.Cwd = seat.ACP.Adapter, seat.Model, workDir(st.Record, seat)
	}
	if !st.Incarnation.IsZero() {
		t := st.Incarnation
		rc.Incarnation = &t
	}
	if ws := st.Workspace; ws != nil {
		rc.SnapshotDigest = ws.SourceDigest
		rc.Workspace = &WorkspaceView{Mode: string(ws.Mode), Isolated: true, SourceDigest: ws.SourceDigest, ResourcesDigest: ws.ResourcesDigest,
			Revision: ws.Revision, Protection: ws.Protection, Resources: ws.ReadOnly}
	}
	if ev := st.Recovery; ev != nil {
		errText := ev.Error
		if ev.Shim != nil {
			errText = strings.ReplaceAll(errText, ev.Shim.Socket, "<shim socket>")
		}
		rc.Recovery = &RecoveryView{State: ev.State, ProcessAlive: ev.ProcessAlive, TurnInFlight: ev.ActivePrompt != 0, Error: errText, CheckedAt: ev.CheckedAt, Resolution: ev.Resolution}
		if ev.ResolvedAt.IsZero() && ev.State == "unreachable" && rc.LauncherView.StartedAt == nil {
			// Execution is unknown: never report the process dead or the session safely stopped.
			rc.State, rc.ProcessAlive = "unreachable", ev.ProcessAlive
		}
	}
	switch {
	case st.PendingHandoff != "":
		rc.Handoff = "pending"
	case st.HandoffAckAt != nil:
		rc.Handoff = "acknowledged"
	}
	if st.FirstTurn != "" {
		rc.FirstTurn = &TurnRef{TurnID: st.FirstTurn}
		if t, ok := l.h.TurnStatus(st.ID, st.FirstTurn); ok {
			rc.FirstTurn.State = string(t.State)
		}
	}
	rc.Controls = Capabilities("acp", l.h.steerOffered(st.ID, st.Steering))
	return rc
}

func (l *Launcher) launchTerminal(w http.ResponseWriter, r *http.Request, b openBody, en ledger.Launch, label string, wsReq *workspace.Request) {
	me := principalID(r)
	fail := func(err error) {
		_, _ = l.launches.Transition(me, en.LaunchID, ledger.LaunchFailed, err.Error())
		code, status := launchErrCode(err)
		writeJSON(w, status, map[string]any{"code": code, "message": err.Error(), "launch_id": en.LaunchID, "session": en.Session, "launch_state": ledger.LaunchFailed})
	}
	if b.Start != nil && !*b.Start {
		fail(errors.New("unsupported: terminal sessions cannot be prepared without starting"))
		return
	}
	var err error
	if b.Context, err = l.h.guardOpen(r.Context(), b.Context); err != nil {
		fail(err)
		return
	}
	sp := *b.Runtime
	if cmd := l.h.cfg.Adapters[sp.Adapter]; len(cmd) == 0 {
		fail(errors.Join(ErrInvalid, errors.New("adapter "+sp.Adapter+" is not configured on this host")))
		return
	}
	if wsReq == nil {
		wsReq = &workspace.Request{Mode: workspace.ModeNew}
	}
	ws, err := l.h.prepareWorkspace(en.Session, sp.Adapter, *wsReq)
	if err != nil {
		fail(errors.Join(ErrWorkspace, err))
		return
	}
	st := sp.seatOf(label, ws.Work)
	env, err := st.Environ(baseEnv(os.Environ()))
	if err != nil {
		fail(err)
		return
	}
	rec := Record{ID: en.Session, Workspace: &ws}
	env = l.h.isolatedEnv(rec, sp.Adapter, env)
	env = withEnv(env, "TETHER_SESSION_ID", en.Session)
	if b.LaunchID != "" {
		env = withEnv(env, "TETHER_LAUNCH_ID", b.LaunchID)
	}
	for k, v := range b.Context {
		if name := "TETHER_" + strings.ToUpper(k); launchEnvName.MatchString(name) {
			env = withEnv(env, name, v)
		}
	}
	out, err := l.term.LaunchTerminal(r.Context(), en.Session, label, sp.Adapter, ws.Work, env, en.LaunchID, b.Context, ws.Root)
	if err != nil {
		fail(err)
		return
	}
	en, _ = l.launches.Transition(me, en.LaunchID, ledger.LaunchStarted, "")
	writeJSON(w, 200, map[string]any{"id": en.Session, "launch_id": en.LaunchID, "launch_state": en.State, "host": hostName(), "transport": "terminal",
		"adapter": sp.Adapter, "cwd": ws.Work, "snapshot_digest": ws.SourceDigest,
		"workspace": WorkspaceView{Mode: string(ws.Mode), Isolated: true, SourceDigest: ws.SourceDigest, ResourcesDigest: ws.ResourcesDigest, Revision: ws.Revision, Protection: ws.Protection, Resources: ws.ReadOnly},
		"terminal":  out, "controls": l.term.TerminalCapabilities()})
}

// prepareWorkspace creates a session's private workspace and plants the adapter's runtime seeds.
func (h *Host) prepareWorkspace(id, adapter string, req workspace.Request) (workspace.Result, error) {
	res, err := workspace.Prepare(h.cfg.WorkspaceRoot, id, req, h.staging)
	if errors.Is(err, workspace.ErrExists) && h.session(id) == nil {
		// A crash between preparing the workspace and persisting the session record (which precedes
		// any start): no agent ever ran in it. Rebuild it under the reserved id.
		h.log.Warn("rebuilding a workspace left by an interrupted launch", "session", id)
		if rerr := workspace.Remove(h.cfg.WorkspaceRoot, id); rerr != nil {
			return res, rerr
		}
		res, err = workspace.Prepare(h.cfg.WorkspaceRoot, id, req, h.staging)
	}
	if err != nil {
		return res, err
	}
	if _, err := workspace.EnsureRuntime(res.Layout, adapter); err != nil {
		return res, err
	}
	if adapter == "agy" && h.cfg.AgyLoginDir != "" {
		if err := workspace.LinkAgyLogin(res.Layout, h.cfg.AgyLoginDir); err != nil {
			return res, err
		}
	}
	if seeds := h.cfg.RuntimeSeeds[adapter]; len(seeds) > 0 {
		if err := workspace.Seed(res.Layout, adapter, seeds); err != nil {
			return res, err
		}
	}
	return res, nil
}

// engineRoutes adds the session engine's routes to the launch API mux.
func (l *Launcher) engineRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /sessions", l.create)
	if l.h.staging != nil {
		st := l.h.staging.Handler()
		mux.Handle("/staging/", http.StripPrefix("/staging", st))
		mux.HandleFunc("POST /staging", func(w http.ResponseWriter, r *http.Request) {
			r2 := r.Clone(r.Context())
			r2.URL.Path, r2.URL.RawPath = "/", ""
			st.ServeHTTP(w, r2)
		})
	}
	mux.HandleFunc("GET /sessions/{id}/capabilities", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if !l.readable(w, r, id) {
			return
		}
		if l.term != nil && l.h.session(id) == nil {
			if _, err := l.term.TerminalStatus(r.Context(), id); err == nil {
				writeJSON(w, 200, map[string]any{"session": id, "transport": "terminal", "controls": l.term.TerminalCapabilities()})
				return
			}
		}
		st, err := l.h.Status(id)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, 200, map[string]any{"session": id, "transport": "acp", "controls": Capabilities("acp", l.h.steerOffered(st.ID, st.Steering))})
	})
	// The capability matrix (CW-20261218-0056): what the session can prove it can do (inbox, receipt,
	// reply, wake from runtime probes; read and post are Ops's to prove with the session's own token).
	mux.HandleFunc("GET /sessions/{id}/readiness", func(w http.ResponseWriter, r *http.Request) {
		if !l.readable(w, r, r.PathValue("id")) {
			return
		}
		v, err := l.h.Readiness(r.PathValue("id"))
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, 200, v)
	})
	mux.HandleFunc("GET /sessions/{id}/checkpoints", func(w http.ResponseWriter, r *http.Request) {
		if !l.readable(w, r, r.PathValue("id")) {
			return
		}
		st, err := l.h.Status(r.PathValue("id"))
		if err != nil {
			writeErr(w, err)
			return
		}
		cks := st.Checkpoints
		if cks == nil {
			cks = []CheckpointRef{}
		}
		writeJSON(w, 200, map[string]any{"session": st.ID, "checkpoints": cks})
	})
	mux.HandleFunc("GET /sessions/{id}/turns", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if !l.readable(w, r, id) {
			return
		}
		if l.h.session(id) == nil {
			writeErr(w, chat.ErrNotFound)
			return
		}
		open := l.h.OpenTurns(id)
		if open == nil {
			open = []ledger.Turn{}
		}
		writeJSON(w, 200, map[string]any{"session": id, "open": open})
	})
	mux.HandleFunc("GET /sessions/{id}/turns/{turn}", func(w http.ResponseWriter, r *http.Request) {
		if !l.readable(w, r, r.PathValue("id")) {
			return
		}
		t, ok := l.h.TurnStatus(r.PathValue("id"), r.PathValue("turn"))
		if !ok {
			writeErr(w, chat.ErrNotFound)
			return
		}
		writeJSON(w, 200, t)
	})
	// Owner-only controls.
	ctl := func(path string, fn func(w http.ResponseWriter, r *http.Request, id string, body controlBody)) {
		mux.HandleFunc(path, func(w http.ResponseWriter, r *http.Request) {
			id, me := r.PathValue("id"), principalID(r)
			if !l.can(me, id, true) {
				writeJSON(w, http.StatusForbidden, map[string]any{"code": "forbidden", "message": "a launcher controls only sessions it launched or holds a control grant on"})
				return
			}
			var body controlBody
			if r.ContentLength != 0 {
				if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
					writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": err.Error()})
					return
				}
			}
			if l.term != nil && l.h.session(id) == nil {
				l.terminalControl(w, r, id, path, body.Hold != nil && *body.Hold)
				return
			}
			fn(w, r, id, body)
		})
	}
	ctl("POST /sessions/{id}/start", func(w http.ResponseWriter, r *http.Request, id string, b controlBody) {
		if len(b.Context) > 0 {
			if err := l.h.SetLaunchContext(id, b.Context); err != nil {
				code, status := "invalid_request", http.StatusBadRequest
				if errors.Is(err, ErrContextConflict) {
					code, status = "context_conflict", http.StatusConflict
				} else if errors.Is(err, chat.ErrNotFound) {
					code, status = "not_found", http.StatusNotFound
				}
				writeJSON(w, status, map[string]any{"code": code, "message": err.Error()})
				return
			}
		}
		st, err := l.h.Start(id)
		if err != nil {
			if en, ok := l.owner(id); ok {
				_, _ = l.launches.Transition(en.Namespace, en.LaunchID, ledger.LaunchFailed, err.Error())
			}
			l.controlErr(w, st, err)
			return
		}
		l.view(w, id)
	})
	ctl("POST /sessions/{id}/wake", func(w http.ResponseWriter, r *http.Request, id string, b controlBody) {
		result, st, err := l.h.Wake(id)
		if err != nil {
			l.controlErr(w, st, err)
			return
		}
		writeJSON(w, 200, map[string]any{"result": result, "session": l.receiptOf(id)})
	})
	ctl("POST /sessions/{id}/stop", func(w http.ResponseWriter, r *http.Request, id string, b controlBody) {
		if st, err := l.h.ShutdownSession(id, 5*time.Second, "stop", b.Expected); err != nil {
			l.controlErr(w, st, err)
			return
		}
		l.view(w, id)
	})
	ctl("POST /sessions/{id}/shutdown", func(w http.ResponseWriter, r *http.Request, id string, b controlBody) {
		grace := 30 * time.Second
		if b.GraceSeconds > 0 && b.GraceSeconds <= 300 {
			grace = time.Duration(b.GraceSeconds) * time.Second
		}
		if st, err := l.h.ShutdownSession(id, grace, "shutdown", b.Expected); err != nil {
			l.controlErr(w, st, err)
			return
		}
		l.view(w, id)
	})
	ctl("POST /sessions/{id}/terminate", func(w http.ResponseWriter, r *http.Request, id string, b controlBody) {
		if st, err := l.h.ShutdownSession(id, time.Second, "terminate", b.Expected); err != nil {
			l.controlErr(w, st, err)
			return
		}
		l.view(w, id)
	})
	ctl("POST /sessions/{id}/restart", func(w http.ResponseWriter, r *http.Request, id string, b controlBody) {
		if st, err := l.h.RestartIncarnation(id, b.Expected); err != nil {
			l.controlErr(w, st, err)
			return
		}
		writeJSON(w, 200, map[string]any{"context": "native_resume", "session": l.receiptOf(id)})
	})
	ctl("POST /sessions/{id}/reboot", func(w http.ResponseWriter, r *http.Request, id string, b controlBody) {
		if st, err := l.h.Reboot(id, b.Checkpoint, b.Expected); err != nil {
			l.controlErr(w, st, err)
			return
		}
		writeJSON(w, 200, map[string]any{"context": "fresh", "session": l.receiptOf(id)})
	})
	ctl("PUT /sessions/{id}/hold", func(w http.ResponseWriter, r *http.Request, id string, b controlBody) {
		if b.Hold == nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": "body: {hold: true|false}"})
			return
		}
		if st, err := l.h.SetMaintenance(r.Context(), id, *b.Hold); err != nil {
			l.controlErr(w, st, err)
			return
		}
		l.view(w, id)
	})
	ctl("POST /sessions/{id}/checkpoint", func(w http.ResponseWriter, r *http.Request, id string, b controlBody) {
		ck, st, err := l.h.Checkpoint(r.Context(), id, b.Handoff, b.Hold != nil && *b.Hold)
		if err != nil {
			l.controlErr(w, st, err)
			return
		}
		writeJSON(w, 200, map[string]any{"checkpoint": ck, "session": l.receiptOf(id)})
	})
	ctl("POST /sessions/{id}/interrupt", func(w http.ResponseWriter, r *http.Request, id string, b controlBody) {
		st, pending, err := l.h.Interrupt(id, b.RunID, b.Expected)
		if err != nil {
			l.controlErr(w, st, err)
			return
		}
		ids := []string{}
		for _, q := range pending {
			ids = append(ids, q.ID)
		}
		writeJSON(w, 200, map[string]any{"result": "cancel_requested", "run_id": st.ActiveRun, "pending_input": ids, "queue_paused": true,
			"message": "only the targeted run is cancelled; pending input stays queued and paused. POST /sessions/{id}/start resumes draining"})
	})
	ctl("POST /sessions/{id}/close", func(w http.ResponseWriter, r *http.Request, id string, b controlBody) {
		if b.When != "idle" {
			writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": "body: {when: \"idle\", expected_incarnation?}; DELETE closes at once"})
			return
		}
		result, err := l.h.CloseWhenIdle(id, principalID(r), b.Expected)
		if err != nil {
			l.controlErr(w, Status{}, err)
			return
		}
		status := http.StatusOK
		if result == "closing" {
			status = http.StatusAccepted
		}
		writeJSON(w, status, map[string]any{"result": result, "session": l.receiptOf(id)})
	})
	ctl("POST /sessions/{id}/recover", func(w http.ResponseWriter, r *http.Request, id string, b controlBody) {
		if st, err := l.h.Recover(id, b.Action); err != nil {
			l.controlErr(w, st, err)
			return
		}
		l.view(w, id)
	})
	send := func(nudge bool) func(w http.ResponseWriter, r *http.Request, id string, b controlBody) {
		return func(w http.ResponseWriter, r *http.Request, id string, b controlBody) {
			if strings.TrimSpace(b.Text) == "" || (b.Sender != "" && !senderRE.MatchString(b.Sender)) {
				writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": "body: {text, client_request_id?, mode?: now|queue|steer, sender?}"})
				return
			}
			text := b.Text
			if b.Sender != "" {
				text = "[from " + b.Sender + "]\n" + text
			}
			mode := b.Mode
			if nudge {
				mode = "queue"
			}
			var res SendResult
			var err error
			applied := ""
			if b.Fallback != "" && mode != "steer" {
				writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": "fallback (queue|interrupt) goes with mode steer"})
				return
			}
			switch mode {
			case "steer":
				res, applied, err = l.h.SteerOr(r.Context(), id, text, b.ClientRequestID, b.Fallback)
			case "", "now", "queue":
				res, err = l.h.SendMode(r.Context(), id, text, b.ClientRequestID, mode)
			default:
				writeJSON(w, http.StatusBadRequest, map[string]any{"code": "invalid_request", "message": "mode is now, queue or steer"})
				return
			}
			if err != nil {
				code, status, result := sendErr(err)
				writeJSON(w, status, map[string]any{"result": result, "code": code, "message": err.Error(), "session": id, "turn_id": res.TurnID})
				return
			}
			out := map[string]any{"result": "delivered", "session": id, "turn_id": res.TurnID, "message_id": res.RunID}
			if res.Queued {
				out["result"], out["message_id"] = "queued", res.QueueID
			}
			if mode == "steer" && applied == "" {
				out["result"] = "steered"
			}
			if applied != "" {
				out["fallback"] = applied // the agent could not take a steer: queue, interrupt or send (idle)
			}
			if res.Duplicate {
				out["duplicate"], out["turn_state"] = true, res.TurnState
			}
			writeJSON(w, 202, out)
		}
	}
	ctl("POST /sessions/{id}/send", send(false))
	ctl("POST /sessions/{id}/nudge", send(true))
	ctl("POST /sessions/{id}/turns/{turn}/reconcile", func(w http.ResponseWriter, r *http.Request, id string, b controlBody) {
		t, err := l.h.ReconcileTurn(id, r.PathValue("turn"), b.Outcome, principalID(r))
		if err != nil {
			status := http.StatusConflict
			if errors.Is(err, ledger.ErrNotFound) {
				status = http.StatusNotFound
			}
			writeJSON(w, status, map[string]any{"code": "reconcile_refused", "message": err.Error()})
			return
		}
		writeJSON(w, 200, t)
	})
}

type controlBody struct {
	Expected        *time.Time `json:"expected_incarnation"`
	Hold            *bool      `json:"hold"`
	Handoff         string     `json:"handoff"`
	Checkpoint      string     `json:"checkpoint"`
	RunID           string     `json:"run_id"`
	Action          string     `json:"action"`
	Text            string     `json:"text"`
	ClientRequestID string     `json:"client_request_id"`
	Mode            string     `json:"mode"`
	// Fallback (send with mode steer): queue or interrupt when the agent cannot take a steer.
	Fallback     string `json:"fallback"`
	Sender       string `json:"sender"`
	Outcome      string `json:"outcome"`
	GraceSeconds int    `json:"grace_seconds"`
	// Context (start only) adds launch context before the session's first start, for example the
	// launch's own correlation_id once the launcher has registered it.
	Context map[string]string `json:"context"`
	// When (close only) is "idle": close once no run is active and nothing is queued.
	When string `json:"when"`
}

func (l *Launcher) receiptOf(id string) Receipt {
	st, _ := l.h.Status(id)
	en, _ := l.owner(id)
	return l.receipt(st, en, false)
}

func (l *Launcher) view(w http.ResponseWriter, id string) { writeJSON(w, 200, l.receiptOf(id)) }

func sendErr(err error) (code string, status int, result string) {
	var adm *ErrAdmission
	switch {
	case errors.Is(err, chat.ErrNotFound):
		return "not_found", http.StatusNotFound, "refused"
	case errors.Is(err, ErrTurnConflict):
		return "turn_conflict", http.StatusConflict, "refused"
	case errors.Is(err, ErrMaintenance):
		return "maintenance_hold", http.StatusConflict, "held"
	case errors.Is(err, chat.ErrBusy):
		return "run_active", http.StatusConflict, "refused"
	case errors.Is(err, ErrConflict):
		return "session_closed", http.StatusConflict, "refused"
	case errors.Is(err, ErrConsumerRequired), errors.Is(err, ErrConsumerMismatch):
		code, status := guardErrCode(err)
		return code, status, "refused"
	case errors.Is(err, ErrInvalid):
		return "invalid_request", http.StatusBadRequest, "refused"
	case errors.Is(err, ErrAgentTurn):
		return "agent_turn", http.StatusConflict, "refused"
	case errors.Is(err, ErrNoActiveRun):
		return "no_active_run", http.StatusConflict, "refused"
	case errors.Is(err, ErrUnsupported):
		return "unsupported", http.StatusConflict, "unsupported"
	case errors.Is(err, ErrQueueFull):
		return "queue_full", http.StatusConflict, "refused"
	case errors.Is(err, ErrClosing):
		return "session_closing", http.StatusConflict, "refused"
	case errors.Is(err, ErrQueuedInput):
		return "queued_input", http.StatusConflict, "refused"
	case errors.Is(err, ErrPrepared):
		return "prepared", http.StatusConflict, "refused"
	case errors.Is(err, ErrRecovery):
		return "recovery_required", http.StatusConflict, "refused"
	case errors.As(err, &adm):
		return "admission_refused", http.StatusTooManyRequests, "refused"
	}
	return "error", http.StatusInternalServerError, "uncertain"
}

func (l *Launcher) controlErr(w http.ResponseWriter, st Status, err error) {
	code, status, _ := sendErr(err)
	switch {
	case errors.Is(err, ErrIncarnation):
		code, status = "incarnation_mismatch", http.StatusConflict
	case errors.Is(err, ErrInvalid):
		code, status = "invalid_request", http.StatusBadRequest
	case code == "error" && strings.Contains(err.Error(), "lease"):
		code, status = "lease", http.StatusConflict
	}
	out := map[string]any{"code": code, "message": err.Error()}
	if st.ID != "" {
		out["state"] = st.State
	}
	writeJSON(w, status, out)
}

// terminalControl routes the control verbs a terminal session supports; the rest are explicit
// unsupported answers.
func (l *Launcher) terminalControl(w http.ResponseWriter, r *http.Request, id, path string, hold bool) {
	op := path[strings.LastIndex(path, "/")+1:]
	caps := l.term.TerminalCapabilities()
	if c, ok := caps[op]; !ok || !strings.HasPrefix(c, "supported") {
		why := c
		if why == "" {
			why = "unsupported: not a terminal operation"
		}
		writeJSON(w, http.StatusConflict, map[string]any{"code": "unsupported", "transport": "terminal", "message": why})
		return
	}
	out, err := l.term.TerminalControl(r.Context(), id, op, hold)
	if err != nil {
		writeJSON(w, http.StatusConflict, map[string]any{"code": "terminal", "message": err.Error()})
		return
	}
	writeJSON(w, 200, out)
}

// sortedKeys is a small helper for deterministic output.
func sortedKeys(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

var _ = context.Background
