package host

import (
	"context"
	"testing"

	chat "github.com/hollis-labs/libs/agent/chat"
	"github.com/hollis-labs/libs/agent/chat/memstore"
	streamhub "github.com/hollis-labs/libs/ui/ui-go/streamhub"
)

// The owner's name for a seat is kept, listed, used by its sessions' cards and dropped on "".
func TestSeatDisplayNames(t *testing.T) {
	h := testHost(t)
	svc, err := chat.NewService(chat.Config{Agents: h.Agents, Log: streamhub.NewMemoryLog(), Control: memstore.NewControl()})
	if err != nil {
		t.Fatal(err)
	}
	h.svc = svc
	st, err := h.OpenSession(context.Background(), "skills")
	if err != nil {
		t.Fatal(err)
	}
	s := h.session(st.ID)
	if err := h.SetSeatName("skills", "  Scout "); err != nil {
		t.Fatal(err)
	}
	if got := s.callerName(); got != "Scout" {
		t.Fatalf("caller name = %q", got)
	}
	s.mu.Lock()
	notice := s.nameNotice
	s.mu.Unlock()
	if !notice {
		t.Error("a running session was not told")
	}
	v, _ := h.Seats()
	for _, x := range v {
		if x.Seat == "skills" && x.DisplayName != "Scout" {
			t.Fatalf("seat view: %+v", x)
		}
	}
	h2 := testHost(t) // a fresh host on another root does not see it
	if h2.seatName("skills") != "" {
		t.Fatal("names leaked across roots")
	}
	h.loadSeatNames()
	if h.seatName("skills") != "Scout" {
		t.Fatal("not kept")
	}
	if err := h.SetSeatName("skills", ""); err != nil || h.seatName("skills") != "" {
		t.Fatalf("drop: %v %q", err, h.seatName("skills"))
	}
	if err := h.SetSeatName("nobody", "x"); err == nil {
		t.Fatal("an unknown seat must be refused")
	}
}

// A new session may name its Surface app, on loopback only.
func TestSessionSurfaceTarget(t *testing.T) {
	for in, ok := range map[string]bool{
		"":                            true,
		"http://127.0.0.1:8191/mcp":   true,
		"http://localhost:8191/mcp":   true,
		"https://127.0.0.1:8191/mcp":  false,
		"http://10.0.0.5:8190/mcp":    false,
		"http://example.com:8190/mcp": false,
	} {
		if _, err := checkSurfaceTarget(in); (err == nil) != ok {
			t.Errorf("%q: err=%v, want ok=%v", in, err, ok)
		}
	}
	h := testHost(t)
	h.cfg.SurfaceMCP = "http://127.0.0.1:8190/mcp"
	svc, err := chat.NewService(chat.Config{Agents: h.Agents, Log: streamhub.NewMemoryLog(), Control: memstore.NewControl()})
	if err != nil {
		t.Fatal(err)
	}
	h.svc = svc
	dev, err := h.OpenSessionFor(context.Background(), "skills", "http://127.0.0.1:8191/mcp")
	if err != nil {
		t.Fatal(err)
	}
	if got := h.session(dev.ID).surfaceBase(); got != "http://127.0.0.1:8191" {
		t.Fatalf("dev session base = %q", got)
	}
	main, err := h.OpenSession(context.Background(), "skills")
	if err != nil {
		t.Fatal(err)
	}
	if got := h.session(main.ID).surfaceBase(); got != "http://127.0.0.1:8190" {
		t.Fatalf("main session base = %q", got)
	}
}
