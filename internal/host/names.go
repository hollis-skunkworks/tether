package host

import (
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	chat "github.com/hollis-labs/libs/agent/chat"
)

// The owner's names for seats: Basalisk's Agent chat lets the owner rename a seat (display
// only; the seat's definition keeps its name) and tells the host, so the cards an agent shows
// carry that name and the agent knows what it is called in the chat. Kept in
// data/seat_names.json.

func (h *Host) seatNamesPath() string { return filepath.Join(h.cfg.Root, "data", "seat_names.json") }

func (h *Host) loadSeatNames() {
	h.namesMu.Lock()
	defer h.namesMu.Unlock()
	h.names = map[string]string{}
	if b, err := os.ReadFile(h.seatNamesPath()); err == nil {
		_ = json.Unmarshal(b, &h.names)
	}
}

// seatName is the owner's name for a seat ("" when none).
func (h *Host) seatName(seat string) string {
	h.namesMu.Lock()
	defer h.namesMu.Unlock()
	return h.names[seat]
}

// SetSeatName keeps the owner's name for a seat ("" drops it) and tells the seat's running
// sessions on their next turn.
func (h *Host) SetSeatName(seat, name string) error {
	if _, ok := h.seat(seat); !ok {
		return fmt.Errorf("%w: seat %s", chat.ErrNotFound, seat)
	}
	name = strings.TrimSpace(name)
	if r := []rune(name); len(r) > 80 {
		name = string(r[:80])
	}
	h.namesMu.Lock()
	if h.names == nil {
		h.names = map[string]string{}
	}
	if h.names[seat] == name {
		h.namesMu.Unlock()
		return nil
	}
	if name == "" {
		delete(h.names, seat)
	} else {
		h.names[seat] = name
	}
	b, _ := json.MarshalIndent(h.names, "", "  ")
	h.namesMu.Unlock()
	tmp := h.seatNamesPath() + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, h.seatNamesPath()); err != nil {
		return err
	}
	h.mu.Lock()
	for _, s := range h.sessions {
		if s.record().Seat == seat {
			s.mu.Lock()
			s.nameNotice = true
			s.mu.Unlock()
		}
	}
	h.mu.Unlock()
	return nil
}

// nameLine tells an agent what the owner calls it in the chat ("" when nothing to say).
func nameLine(name string) string {
	if name == "" {
		return ""
	}
	return "In this chat the owner calls you " + name + "."
}

// checkSurfaceTarget accepts a Surface MCP endpoint a client asks a new session to use: http
// on a loopback address only, so a session's calls cannot be sent off the machine.
func checkSurfaceTarget(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", nil
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "http" || u.Host == "" {
		return "", fmt.Errorf("surface_mcp must be an http URL, got %q", raw)
	}
	switch u.Hostname() {
	case "127.0.0.1", "localhost", "::1":
		return raw, nil
	}
	return "", fmt.Errorf("surface_mcp must be on a loopback address, got %q", u.Hostname())
}
