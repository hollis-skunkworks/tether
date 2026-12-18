// Package attach is manual local attach (CW-20261218-0056): a local agent that Tether did not launch
// gets the same per-instance identity and renewable grants as a launched session (ops, gateway,
// messaging holders under session:tether/<seat>/<id>, its own credential family), without a host.
//
//	tether attach --ops-actor /path/ops-actor.json --seat ops-lead --handle mac1 [--env-file f]
//	              [--mailbox-dir d] [--close-on-exit]
//
// It prints one JSON line (session, principal, env paths, facts such as token_jti, readiness) and
// holds until interrupted. The agent reads the env file (paths and identifiers only, never a
// credential). Seat and instance stay distinct: the seat is the profile key, the instance is the
// generated id. On exit the holders stop (tokens expire on their own); --close-on-exit revokes the
// family. With --mailbox-dir, the mailbox pump runs with no wake target: pointers go to
// <dir>/<id>.pointers.jsonl and readiness reports wake as manual_no_target.
package attach

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/hollis-skunkworks/tether/internal/lifecycle"
	"github.com/hollis-skunkworks/tether/internal/mailbox"
	"github.com/hollis-skunkworks/tether/internal/opsactor"
)

var handleRE = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,31}$`)

// Options is one attach.
type Options struct {
	Config      opsactor.Config
	Seat        string
	Handle      string
	EnvFile     string
	MailboxDir  string
	CloseOnExit bool
	// ID is the instance id (default local-<handle>-<random>).
	ID  string
	Log *slog.Logger
	// Source builds the mailbox's Messaging view (default HTTP against Config.Messaging.URL).
	Source func(url, tokenFile string) mailbox.Source
}

// Result is the line printed at attach.
type Result struct {
	Session   string            `json:"session"`
	Seat      string            `json:"seat"`
	Handle    string            `json:"instance_handle"`
	Principal string            `json:"principal"`
	Env       map[string]string `json:"env"`
	Facts     map[string]string `json:"facts,omitempty"`
	EnvFile   string            `json:"env_file,omitempty"`
	Readiness map[string]Row    `json:"readiness"`
}

// Row is one readiness entry (the launch API's matrix, for a local instance).
type Row struct {
	OK       *bool  `json:"ok"`
	Reason   string `json:"reason,omitempty"`
	Evidence string `json:"evidence,omitempty"`
	Owner    string `json:"owner"`
}

// Attached is a running attach.
type Attached struct {
	Result
	o      Options
	h      *opsactor.Holder
	pump   *mailbox.Pump
	notify *notifyTarget
}

// Attach starts the holders (and the pump) and returns once the first ops token is there or ctx ends.
func Attach(ctx context.Context, o Options) (*Attached, error) {
	if err := o.Config.Valid(); err != nil {
		return nil, err
	}
	if o.Seat == "" || !handleRE.MatchString(o.Handle) {
		return nil, errors.New("attach needs --seat and --handle ([a-z0-9-], at most 32)")
	}
	if o.ID == "" {
		b := make([]byte, 4)
		_, _ = rand.Read(b)
		o.ID = "local-" + o.Handle + "-" + hex.EncodeToString(b)
	}
	if o.Log == nil {
		o.Log = slog.Default()
	}
	prefix := o.Config.SessionPrefix
	if prefix == "" {
		prefix = "tether"
	}
	a := &Attached{o: o, h: &opsactor.Holder{Source: func() (opsactor.Config, bool) { return o.Config, true }, Log: o.Log}}
	a.Session, a.Seat, a.Handle = o.ID, o.Seat, o.Handle
	a.Principal = "session:" + prefix + "/" + o.Seat + "/" + o.ID
	var mu sync.Mutex
	a.Facts = map[string]string{}
	env, err := a.h.PreStart(ctx, lifecycle.PreStart{Session: o.ID, Seat: o.Seat,
		Context: map[string]string{"instance_handle": o.Handle, "mode": "manual_attach"},
		Facts:   func(k, v string) { mu.Lock(); a.Facts[k] = v; mu.Unlock() }})
	if err != nil {
		return nil, err
	}
	env["TETHER_INSTANCE_HANDLE"] = o.Handle
	env["TETHER_SESSION_ID"] = o.ID
	a.Env = env
	if o.EnvFile != "" {
		if err := writeEnvFile(o.EnvFile, env); err != nil {
			a.Close(ctx)
			return nil, err
		}
		a.EnvFile = o.EnvFile
	}
	a.Readiness = map[string]Row{
		"read": {Owner: "ops", Reason: "proven by Ops (assignment_get) with the instance's ops token", Evidence: "token_jti " + a.Facts["token_jti"]},
		"post": {Owner: "ops", Reason: "proven by Ops (status_post) with the instance's ops token", Evidence: "token_jti " + a.Facts["token_jti"]},
	}
	a.startMailbox(ctx)
	return a, nil
}

func (a *Attached) startMailbox(ctx context.Context) {
	no := func(reason string) {
		f := false
		for _, c := range []string{"inbox", "receipt", "reply", "wake"} {
			a.Readiness[c] = Row{OK: &f, Owner: "tether", Reason: reason}
		}
	}
	m := a.o.Config.Messaging
	if m == nil || m.URL == "" {
		no("messaging_not_configured: ops_actor.messaging with url")
		return
	}
	if a.o.MailboxDir == "" {
		no("no_mailbox: pass --mailbox-dir to run the pump")
		return
	}
	store, err := mailbox.OpenStore(filepath.Join(a.o.MailboxDir, a.Session+".json"))
	if err != nil {
		no("mailbox store: " + err.Error())
		return
	}
	src := a.o.Source
	if src == nil {
		principal, seat, handle := a.Principal, a.Seat, a.Handle
		src = func(url, tok string) mailbox.Source {
			return &mailbox.HTTPSource{URL: url, TokenFile: tok, Expect: func(addr, got string) error {
				if got != principal || !strings.HasPrefix(addr, seat+"."+handle+"@") {
					return fmt.Errorf("endpoint_not_instance: %s (bound to %q) is not %s.%s@<domain> for %s", addr, got, seat, handle, principal)
				}
				return nil
			}}
		}
	}
	a.notify = &notifyTarget{path: filepath.Join(a.o.MailboxDir, a.Session+".pointers.jsonl")}
	p, err := mailbox.New(mailbox.Config{Session: a.Session, Scope: a.Session, AcceptUnscoped: true, Store: store, Log: a.o.Log},
		src(m.URL, a.o.Config.MessagingTokenFile(a.Session)), a.notify)
	if err != nil {
		no(err.Error())
		return
	}
	if err := p.Start(ctx); err != nil {
		no("endpoint_unbound: " + err.Error())
		return
	}
	a.pump = p
	t, f := true, false
	st := p.Status()
	a.Readiness["inbox"] = Row{OK: &t, Owner: "tether", Evidence: "whoami answered " + st.Address + " for the instance's own token"}
	agent := Row{OK: &t, Owner: "tether", Evidence: "messaging mcp --token-file $MESSAGING_TOKEN_FILE --session $MESSAGING_SESSION"}
	a.Readiness["receipt"], a.Readiness["reply"] = agent, agent
	a.Readiness["wake"] = Row{OK: &f, Owner: "tether", Reason: "manual_no_target",
		Evidence: "a local agent has no Tether session to wake; pointers are appended to " + a.notify.path}
}

// Close stops the pump and the holders; with CloseOnExit it revokes the instance's credential family.
func (a *Attached) Close(ctx context.Context) error {
	if a.pump != nil {
		a.pump.Stop()
	}
	kind := lifecycle.Exited
	if a.o.CloseOnExit {
		kind = lifecycle.Closed
	}
	return a.h.Handle(ctx, lifecycle.Event{Kind: kind, Session: a.Session, Seat: a.Seat})
}

// notifyTarget is the local instance's wake target: it records pointers (never message text).
type notifyTarget struct {
	path string
	mu   sync.Mutex
}

func (n *notifyTarget) State(string) mailbox.TargetState { return mailbox.Idle }

func (n *notifyTarget) Wake(_ context.Context, session, text, requestID string) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	f, err := os.OpenFile(n.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	b, _ := json.Marshal(map[string]string{"at": time.Now().UTC().Format(time.RFC3339), "session": session, "request_id": requestID, "pointer": text})
	_, err = f.Write(append(b, '\n'))
	return err
}

func writeEnvFile(path string, env map[string]string) error {
	keys := make([]string, 0, len(env))
	for k := range env {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b []byte
	for _, k := range keys {
		b = fmt.Appendf(b, "%s=%s\n", k, env[k])
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o600)
}

// Main is `tether attach`.
func Main(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("attach", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfgPath := fs.String("ops-actor", "", "ops_actor JSON settings (warden, launcher credential path, state_root, gateway, messaging)")
	var o Options
	fs.StringVar(&o.Seat, "seat", "", "seat (profile) key, e.g. ops-lead")
	fs.StringVar(&o.Handle, "handle", "", "short instance handle")
	fs.StringVar(&o.EnvFile, "env-file", "", "write the agent's environment (paths only) here, 0600")
	fs.StringVar(&o.MailboxDir, "mailbox-dir", "", "run the mailbox pump; pointers go to <dir>/<id>.pointers.jsonl")
	fs.BoolVar(&o.CloseOnExit, "close-on-exit", false, "revoke the instance's credential family on exit")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	b, err := os.ReadFile(*cfgPath)
	if err != nil {
		fmt.Fprintln(stderr, "attach: --ops-actor:", err)
		return 2
	}
	if err := json.Unmarshal(b, &o.Config); err != nil {
		fmt.Fprintln(stderr, "attach: --ops-actor:", err)
		return 2
	}
	o.Log = slog.New(slog.NewTextHandler(stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	startCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	a, err := Attach(startCtx, o)
	cancel()
	if err != nil {
		fmt.Fprintln(stderr, "attach:", err)
		return 1
	}
	line, _ := json.Marshal(a.Result)
	fmt.Fprintln(stdout, string(line))
	<-ctx.Done()
	closeCtx, cancel2 := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel2()
	if err := a.Close(closeCtx); err != nil {
		fmt.Fprintln(stderr, "attach: close:", err)
		return 1
	}
	return 0
}
