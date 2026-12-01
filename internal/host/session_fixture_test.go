package host

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
	"github.com/hollis-labs/libs/agent/chat/memstore"
	streamhub "github.com/hollis-labs/libs/ui/ui-go/streamhub"
)

// msgEnv runs fixture ACP seats for chat lifecycle tests.
type msgEnv struct {
	t       *testing.T
	h       *Host
	svc     *chat.Service
	srv     *httptest.Server
	boot    string
	root    string
	handler http.Handler
	log     streamhub.Log
	ctl     chat.Control
}

func newMsgEnv(t *testing.T, boot, root string, loop bool) *msgEnv {
	t.Helper()
	var calls []string
	up := fakeSurfaceMCP(t, &calls)
	t.Cleanup(up.Close)
	if boot == "" {
		boot = t.TempDir()
		writeSeat(t, boot, "a", "continuity")
		writeSeat(t, boot, "b", "continuity")
		writeSeat(t, boot, "c", "concurrent")
	}
	if root == "" {
		root = t.TempDir()
	}
	h, err := New(Config{BootRoot: boot, Root: root, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Adapters: map[string][]string{"claude": {os.Args[0], "-test.run=^$"}}, SurfaceMCP: up.URL, SurfaceName: "basalisk", SelfURL: "http://127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	var lg streamhub.Log = streamhub.NewMemoryLog()
	var ctl chat.Control = memstore.NewControl()
	svc, err := chat.NewService(chat.Config{Agents: h.Agents, Log: lg, Control: ctl})
	if err != nil {
		t.Fatal(err)
	}
	if loop {
		h.SetService(svc)
	} else {
		h.svc = svc
	}
	t.Cleanup(func() {
		h.BeginShutdown()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = svc.Close(ctx)
		h.Shutdown()
	})
	return &msgEnv{t: t, h: h, svc: svc, boot: boot, root: root, handler: h.SessionHandler(http.NotFoundHandler()), log: lg, ctl: ctl}
}

// warm opens the seat's session and runs one turn so its agent runs and holds its proxy token.
func (e *msgEnv) warm(seat string) Status {
	e.t.Helper()
	ctx := context.Background()
	st, err := e.h.OpenSession(ctx, seat)
	if err != nil {
		e.t.Fatal(err)
	}
	if _, err := e.svc.Submit(ctx, st.ConversationID, chat.Turn{Text: "hello"}); err != nil {
		e.t.Fatal(err)
	}
	e.idle(st.ID)
	return st
}

func (e *msgEnv) idle(sessionID string) {
	e.t.Helper()
	s := e.h.session(sessionID)
	time.Sleep(50 * time.Millisecond)
	eventually(e.t, func() bool {
		s.mu.Lock()
		tok, cur := s.mcpToken, s.cur
		s.mu.Unlock()
		return cur == nil && tok != "" && s.status().ActiveRun == ""
	})
}
