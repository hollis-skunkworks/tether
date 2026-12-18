package attach

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hollis-skunkworks/tether/internal/mailbox"
	"github.com/hollis-skunkworks/tether/internal/opsactor"
)

// fakeWarden logs every call; `actor hold` writes a token and status and waits for TERM.
func fakeWarden(t *testing.T, dir string) string {
	t.Helper()
	script := filepath.Join(dir, "warden")
	body := `#!/bin/sh
echo "$*" >> ` + filepath.Join(dir, "calls") + `
case "$1" in request) echo "req_fake granted"; exit 0;; esac
case "$2" in
revoke) exit 0;;
hold)
  while [ $# -gt 0 ]; do case "$1" in --token-out) T="$2";; --status-file) S="$2";; --state-dir) D="$2";; esac; shift; done
  [ -f "$D/session.parent" ] || echo "parent" > "$D/session.parent"
  echo "tok" > "$T"; echo '{"first_jti":"jti-'$$'"}' > "$S"
  trap 'exit 0' TERM; while :; do sleep 0.1; done;;
esac
`
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	return script
}

func config(t *testing.T) (opsactor.Config, string) {
	dir := t.TempDir()
	return opsactor.Config{WardenCmd: fakeWarden(t, dir), WardenURL: "https://warden.test", AgentCredential: "/x/launcher.parent",
		AgentSub: "agent:tether/mac", StateRoot: filepath.Join(dir, "root")}, dir
}

func calls(dir string) string { b, _ := os.ReadFile(filepath.Join(dir, "calls")); return string(b) }

type src struct {
	mu   sync.Mutex
	msgs map[string]mailbox.Message
	ch   chan mailbox.Alert
}

func (s *src) Whoami(context.Context) (string, error) { return "ops-lead.mac1@agent-system", nil }
func (s *src) Get(_ context.Context, id string) (mailbox.Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.msgs[id], nil
}
func (s *src) Unread(context.Context) ([]mailbox.Message, error) { return nil, nil }
func (s *src) Alerts(ctx context.Context, _ string, fn func(mailbox.Alert) error) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case a := <-s.ch:
			if err := fn(a); err != nil {
				return err
			}
		}
	}
}

// Two local instances of one seat attach concurrently: distinct instance ids, principals, state dirs
// and token files (independent credential families); the env file holds paths only, 0600.
func TestConcurrentAttachesAreIsolated(t *testing.T) {
	c, dir := config(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	res := make([]*Attached, 2)
	errs := make([]error, 2)
	for i, h := range []string{"mac1", "mac2"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res[i], errs[i] = Attach(ctx, Options{Config: c, Seat: "ops-lead", Handle: h, EnvFile: filepath.Join(dir, h+".env")})
		}()
	}
	wg.Wait()
	for i := range res {
		if errs[i] != nil {
			t.Fatal(errs[i])
		}
		t.Cleanup(func() { _ = res[i].Close(context.Background()) })
	}
	a, b := res[0], res[1]
	if a.Session == b.Session || a.Principal == b.Principal || a.Env["OPS_TOKEN_FILE"] == b.Env["OPS_TOKEN_FILE"] {
		t.Fatalf("not isolated: %+v / %+v", a.Result, b.Result)
	}
	if !strings.HasPrefix(a.Session, "local-mac1-") || a.Principal != "session:tether/ops-lead/"+a.Session || a.Seat != "ops-lead" {
		t.Fatalf("identity %+v", a.Result)
	}
	if a.Facts["token_jti"] == "" || a.Facts["token_jti"] == b.Facts["token_jti"] {
		t.Fatalf("facts %v %v", a.Facts, b.Facts)
	}
	for _, sub := range []string{"--sub " + a.Principal, "--sub " + b.Principal} {
		if !strings.Contains(calls(dir), sub) {
			t.Fatalf("no holder for %s\n%s", sub, calls(dir))
		}
	}
	fi, err := os.Stat(a.EnvFile)
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("env file %v %v", fi, err)
	}
	env, _ := os.ReadFile(a.EnvFile)
	if !strings.Contains(string(env), "OPS_TOKEN_FILE="+a.Env["OPS_TOKEN_FILE"]) || !strings.Contains(string(env), "TETHER_INSTANCE_HANDLE=mac1") ||
		strings.Contains(string(env), "parent") {
		t.Fatalf("env file:\n%s", env)
	}
	if r := a.Readiness["wake"]; r.OK == nil || *r.OK || !strings.HasPrefix(r.Reason, "messaging_not_configured") {
		t.Fatalf("readiness without messaging: %+v", r)
	}
	// Exit without --close-on-exit stops holders and never revokes.
	if err := a.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(calls(dir), "actor revoke") {
		t.Fatalf("revoked without --close-on-exit\n%s", calls(dir))
	}
}

// With messaging and a mailbox dir: inbox is proven, wake is manual_no_target, and mail is recorded
// as a pointer (never its text). --close-on-exit revokes the family.
func TestAttachMailboxPointersAndClose(t *testing.T) {
	c, dir := config(t)
	c.Messaging = &opsactor.Gateway{Scopes: "messaging.agent,messaging.read", URL: "https://messaging.test"}
	s := &src{msgs: map[string]mailbox.Message{}, ch: make(chan mailbox.Alert, 4)}
	mbox := filepath.Join(dir, "mbox")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	a, err := Attach(ctx, Options{Config: c, Seat: "ops-lead", Handle: "mac1", MailboxDir: mbox, CloseOnExit: true,
		Source: func(url, tok string) mailbox.Source {
			if url != "https://messaging.test" || tok != c.MessagingTokenFile(a0(tok)) {
				t.Errorf("source %s %s", url, tok)
			}
			return s
		}})
	if err != nil {
		t.Fatal(err)
	}
	if a.Env["MESSAGING_SESSION"] != a.Session || a.Env["MESSAGING_TOKEN_FILE"] == "" {
		t.Fatalf("env %v", a.Env)
	}
	if r := a.Readiness["inbox"]; r.OK == nil || !*r.OK {
		t.Fatalf("inbox %+v", r)
	}
	if r := a.Readiness["wake"]; r.OK == nil || *r.OK || r.Reason != "manual_no_target" {
		t.Fatalf("wake %+v", r)
	}
	s.mu.Lock()
	s.msgs["msg_1"] = mailbox.Message{ID: "msg_1", From: "pm@agent-system", To: "ops-lead.mac1@agent-system", Status: "queued", Kind: "request"}
	s.mu.Unlock()
	s.ch <- mailbox.Alert{Seq: "1", ID: "msg_1", From: "pm@agent-system", To: "ops-lead.mac1@agent-system"}
	ptr := filepath.Join(mbox, a.Session+".pointers.jsonl")
	deadline := time.Now().Add(5 * time.Second)
	var b []byte
	for time.Now().Before(deadline) {
		if b, _ = os.ReadFile(ptr); len(b) > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	var line map[string]string
	if err := json.Unmarshal(bytes.TrimSpace(b), &line); err != nil || line["request_id"] != "mbx-msg_1-0" || !strings.Contains(line["pointer"], "msg_1") {
		t.Fatalf("pointer file %q: %v", b, err)
	}
	if err := a.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(calls(dir), "actor revoke --url https://warden.test --sub "+a.Principal) {
		t.Fatalf("no revoke\n%s", calls(dir))
	}
}

// a0 recovers the session id from a token path <root>/actors/<id>/out/messaging.token.
func a0(tok string) string { return filepath.Base(filepath.Dir(filepath.Dir(tok))) }

func TestMainRejectsBadInput(t *testing.T) {
	var out, errb bytes.Buffer
	if code := Main([]string{"--seat", "x"}, &out, &errb); code != 2 {
		t.Fatalf("no --ops-actor: %d %s", code, errb.String())
	}
	c, dir := config(t)
	p := filepath.Join(dir, "oa.json")
	b, _ := json.Marshal(c)
	_ = os.WriteFile(p, b, 0o600)
	errb.Reset()
	if code := Main([]string{"--ops-actor", p, "--seat", "ops-lead", "--handle", "Bad Handle"}, &out, &errb); code != 1 || !strings.Contains(errb.String(), "--handle") {
		t.Fatalf("bad handle: %d %s", code, errb.String())
	}
}
