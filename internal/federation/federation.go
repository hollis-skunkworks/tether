// Package federation lets seat hosts on one network message each other's seats as seat@instance.
// It holds the peer list (data/peers.json), the HTTP transport the router forwards through, the
// peer seat cache behind list_seats, and the peer-only routes served on the -peer-addr listener.
//
// Trust is mutual and static: host A forwards to B only if A lists B, and B accepts only if B
// lists A, each with its own token. The sender's instance is the one whose token authenticated
// the request, never anything in the body. Tokens are read from files, compared in constant
// time and never logged or echoed.
package federation

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/hollis-skunkworks/seat-host/internal/messaging"
)

// PeerConfig is one entry of peers.json.
type PeerConfig struct {
	Instance        string `json:"instance"`          // the peer's instance name (its -instance)
	URL             string `json:"url"`               // the peer's -peer-addr listener, e.g. http://100.64.0.2:8791
	SendTokenFile   string `json:"send_token_file"`   // the token this host presents to the peer
	AcceptTokenFile string `json:"accept_token_file"` // the token the peer must present to this host
}

// File is peers.json.
type File struct {
	Peers []PeerConfig `json:"peers"`
}

type peer struct {
	instance string
	url      string
	send     string   // bearer presented to the peer
	accept   [32]byte // sha256 of the bearer the peer must present
}

// Peers is the peer list in force. It implements messaging.Remote.
type Peers struct {
	self   string
	peers  map[string]*peer
	client *http.Client

	// SeatsTTL is how long a peer's seat list is cached (default 30s).
	SeatsTTL time.Duration
	// Log gets a warning when a peer's seat list cannot be fetched (default slog.Default()).
	Log *slog.Logger

	mu    sync.Mutex
	cache map[string]seatCache
}

type seatCache struct {
	at     time.Time
	ok     bool
	reason string // when not ok: PeerNotAllowed or PeerUnreachable
	seats  []Seat
}

// Why a peer's seat list is unavailable.
const (
	PeerNotAllowed  = "not_allowed" // the peer refused this host's token (401/403)
	PeerUnreachable = "unreachable" // anything else: no answer, an error, an unreadable list
)

// PeerStatus is one peer as list_seats reports it.
type PeerStatus struct {
	Instance  string `json:"instance"`
	Reachable bool   `json:"reachable"`
	Reason    string `json:"reason,omitempty"`
}

// Seat is a seat on a peer host, as GET /peer/seats describes it.
type Seat struct {
	ID          string `json:"id"`
	Name        string `json:"name,omitempty"`
	Summary     string `json:"summary,omitempty"`
	Shape       string `json:"shape,omitempty"`
	SessionOpen bool   `json:"session_open"`
}

// RemoteSeat is a peer's seat for list_seats: Seat.ID is qualified as seat@instance.
type RemoteSeat struct {
	Seat
	Instance string
	Offline  bool // the peer did not answer; SessionOpen is false
}

var nameRE = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

// ValidInstance checks an instance name: letters, digits, '.', '_' and '-', at most 64.
func ValidInstance(name string) error {
	if !nameRE.MatchString(name) {
		return fmt.Errorf("instance %q: use letters, digits, '.', '_' or '-' (at most 64)", name)
	}
	return nil
}

func readToken(path, base string) (string, error) {
	if path == "" {
		return "", errors.New("token file not set")
	}
	if !filepath.IsAbs(path) {
		path = filepath.Join(base, path)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return "", err // the error names the file, never its content
	}
	t := strings.TrimSpace(string(b))
	if t == "" {
		return "", fmt.Errorf("%s is empty", path)
	}
	return t, nil
}

// Load reads the peer list at path (relative token files are relative to its directory). A
// missing file is no peers: seat@<self> still works, any other instance is unknown_peer.
func Load(path, self string) (*Peers, error) {
	if err := ValidInstance(self); err != nil {
		return nil, err
	}
	p := &Peers{self: self, peers: map[string]*peer{}, cache: map[string]seatCache{}, SeatsTTL: 30 * time.Second,
		client: &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{
			// A dial that times out is unreachable (nothing was sent), not an unknown outcome.
			DialContext:         (&net.Dialer{Timeout: 3 * time.Second}).DialContext,
			MaxIdleConnsPerHost: 4, IdleConnTimeout: 90 * time.Second, ResponseHeaderTimeout: 10 * time.Second,
		}}}
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return p, nil
	}
	if err != nil {
		return nil, err
	}
	var f File
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&f); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	// Every token in the file is distinct, whatever its role: a token used twice (one peer's send
	// and another's accept, two sends, two accepts, or both directions of one peer) would let
	// whoever holds it speak as someone else. The same file twice is the same token.
	seen := map[[32]byte]string{} // digest -> where it was first seen (peer, role, file)
	distinct := func(tok, where string) error {
		sum := sha256.Sum256([]byte(tok))
		if first, dup := seen[sum]; dup {
			return fmt.Errorf("%s holds the same token as %s; every token in peers.json must be distinct (one per peer and direction)", where, first)
		}
		seen[sum] = where
		return nil
	}
	for i, pc := range f.Peers {
		where := fmt.Sprintf("%s: peers[%d]", path, i)
		if err := ValidInstance(pc.Instance); err != nil {
			return nil, fmt.Errorf("%s: %w", where, err)
		}
		if pc.Instance == self {
			return nil, fmt.Errorf("%s: %q is this host's own instance", where, pc.Instance)
		}
		if p.peers[pc.Instance] != nil {
			return nil, fmt.Errorf("%s: %q is listed twice", where, pc.Instance)
		}
		u, err := url.Parse(pc.URL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
			return nil, fmt.Errorf("%s: url must be http(s)://host:port", where)
		}
		send, err := readToken(pc.SendTokenFile, filepath.Dir(path))
		if err != nil {
			return nil, fmt.Errorf("%s: send_token_file: %w", where, err)
		}
		accept, err := readToken(pc.AcceptTokenFile, filepath.Dir(path))
		if err != nil {
			return nil, fmt.Errorf("%s: accept_token_file: %w", where, err)
		}
		if err := distinct(send, fmt.Sprintf("peer %q send_token_file (%s)", pc.Instance, pc.SendTokenFile)); err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		if err := distinct(accept, fmt.Sprintf("peer %q accept_token_file (%s)", pc.Instance, pc.AcceptTokenFile)); err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		p.peers[pc.Instance] = &peer{instance: pc.Instance, url: strings.TrimRight(pc.URL, "/"), send: send, accept: sha256.Sum256([]byte(accept))}
	}
	return p, nil
}

// Instance is this host's instance name.
func (p *Peers) Instance() string { return p.self }

// Peer reports whether the instance is listed.
func (p *Peers) Peer(instance string) bool { return p.peers[instance] != nil }

// Instances are the listed peers, sorted.
func (p *Peers) Instances() []string {
	out := make([]string, 0, len(p.peers))
	for name := range p.peers {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// Authenticate names the peer whose accept token the request presents, if any. Every peer's
// digest is compared, in constant time.
func (p *Peers) Authenticate(r *http.Request) (string, bool) {
	tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || tok == "" {
		return "", false
	}
	sum := sha256.Sum256([]byte(tok))
	found := ""
	for _, pr := range p.peers {
		if subtle.ConstantTimeCompare(sum[:], pr.accept[:]) == 1 {
			found = pr.instance
		}
	}
	return found, found != ""
}

func (p *Peers) do(ctx context.Context, pr *peer, method, path string, body any) (*http.Response, error) {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, pr.url+path, rd)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+pr.send)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := p.client.Do(req)
	if err != nil {
		var op *net.OpError
		if errors.As(err, &op) && op.Op == "dial" {
			return nil, fmt.Errorf("%w: %s: %v", messaging.ErrUnreachable, pr.instance, op.Err)
		}
		return nil, fmt.Errorf("peer %s: %w", pr.instance, err)
	}
	return resp, nil
}

// Forward posts one message to the peer's /peer/messages. A 401 or 403 (the peer does not list
// this host, or the token is wrong) is refused peer_not_allowed; another 4xx peer_rejected. A
// connection failure wraps messaging.ErrUnreachable; a 5xx or an unreadable answer is an
// unknown outcome (the router retries with the same key).
func (p *Peers) Forward(ctx context.Context, instance string, e messaging.Envelope) (messaging.Result, error) {
	pr := p.peers[instance]
	if pr == nil {
		return messaging.Result{Status: messaging.StatusRefused, Reason: messaging.ReasonUnknownPeer}, nil
	}
	resp, err := p.do(ctx, pr, http.MethodPost, "/peer/messages", e)
	if err != nil {
		return messaging.Result{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	switch {
	case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden:
		return messaging.Result{Status: messaging.StatusRefused, Reason: messaging.ReasonPeerNotAllowed}, nil
	case resp.StatusCode >= 400 && resp.StatusCode < 500:
		return messaging.Result{Status: messaging.StatusRefused, Reason: messaging.ReasonPeerRejected}, nil
	case resp.StatusCode != http.StatusOK:
		return messaging.Result{}, fmt.Errorf("peer %s: HTTP %d", instance, resp.StatusCode)
	}
	var res messaging.Result
	if err := json.Unmarshal(body, &res); err != nil {
		return messaging.Result{}, fmt.Errorf("peer %s: unreadable answer", instance)
	}
	switch res.Status {
	case messaging.StatusDelivered, messaging.StatusQueued, messaging.StatusHeld, messaging.StatusRefused,
		messaging.StatusExpired, messaging.StatusCancelled, messaging.StatusUnknown:
	default:
		return messaging.Result{}, fmt.Errorf("peer %s: unknown status %q", instance, res.Status)
	}
	if res.ID == "" && res.Status != messaging.StatusRefused {
		return messaging.Result{}, fmt.Errorf("peer %s: answer without a message id", instance)
	}
	res.ID, res.Reason = clip(res.ID, 128), clip(res.Reason, 64)
	return res, nil
}

func clip(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

// RemoteSeats lists every peer's seats, from a cache refreshed after SeatsTTL, and whether each
// peer answered. A peer that does not answer shows its last known seats as offline (none if it
// never answered); each failed refresh logs one warning (instance, reason and HTTP status only).
func (p *Peers) RemoteSeats(ctx context.Context) ([]RemoteSeat, []PeerStatus) {
	names := p.Instances()
	var wg sync.WaitGroup
	for _, name := range names {
		p.mu.Lock()
		c, ok := p.cache[name]
		p.mu.Unlock()
		if ok && time.Since(c.at) < p.SeatsTTL {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			seats, code, err := p.fetchSeats(ctx, p.peers[name])
			p.mu.Lock()
			defer p.mu.Unlock()
			if err != nil {
				reason := PeerUnreachable
				if code == http.StatusUnauthorized || code == http.StatusForbidden {
					reason = PeerNotAllowed
				}
				log := p.Log
				if log == nil {
					log = slog.Default()
				}
				log.Warn("federation: peer seat list unavailable", "instance", name, "reason", reason, "status", code)
				p.cache[name] = seatCache{at: time.Now(), ok: false, reason: reason, seats: p.cache[name].seats}
				return
			}
			p.cache[name] = seatCache{at: time.Now(), ok: true, seats: seats}
		}()
	}
	wg.Wait()
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []RemoteSeat
	peers := make([]PeerStatus, 0, len(names))
	for _, name := range names {
		c := p.cache[name]
		peers = append(peers, PeerStatus{Instance: name, Reachable: c.ok, Reason: c.reason})
		for _, s := range c.seats {
			rs := RemoteSeat{Seat: s, Instance: name, Offline: !c.ok}
			rs.ID = s.ID + "@" + name
			if !c.ok {
				rs.SessionOpen = false
			}
			out = append(out, rs)
		}
	}
	return out, peers
}

const maxPeerSeats = 200

// fetchSeats gets the peer's seat list; code is the HTTP status (0 when there was no answer).
func (p *Peers) fetchSeats(ctx context.Context, pr *peer) ([]Seat, int, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	resp, err := p.do(ctx, pr, http.MethodGet, "/peer/seats", nil)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, resp.StatusCode, fmt.Errorf("peer %s: HTTP %d", pr.instance, resp.StatusCode)
	}
	var v struct {
		Seats []Seat `json:"seats"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&v); err != nil {
		return nil, resp.StatusCode, fmt.Errorf("peer %s: unreadable seat list", pr.instance)
	}
	out := make([]Seat, 0, len(v.Seats))
	for _, s := range v.Seats {
		if !validSeat(s.ID) || len(out) >= maxPeerSeats {
			continue
		}
		s.Name, s.Summary, s.Shape = clip(s.Name, 128), clip(s.Summary, 512), clip(s.Shape, 32)
		out = append(out, s)
	}
	return out, resp.StatusCode, nil
}

// validSeat: a bare seat id from another host (no '@', no spaces or control characters).
func validSeat(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for _, r := range id {
		if r == '@' || r == '[' || r == ']' || unicode.IsSpace(r) || unicode.IsControl(r) || !unicode.IsPrint(r) {
			return false
		}
	}
	return true
}
