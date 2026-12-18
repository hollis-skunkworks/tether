package mailbox

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

// ErrNotFound is a message that does not exist or is not the session's.
var ErrNotFound = errors.New("message not found")

// HTTPSource reads Messaging as the session: a Warden token (messaging.agent, messaging.read) read
// from TokenFile on every request, so the holder's renewals apply without a restart. The token is
// never logged or returned.
type HTTPSource struct {
	URL       string // Messaging base URL
	TokenFile string
	Client    *http.Client // default: 15s timeout for requests; the alerts stream has none
	// Expect, when set, checks whoami's answer: an instance is ready only on its own endpoint (bound
	// to its own principal), never on a shared seat endpoint (CW-20261218-0053 #32234).
	Expect func(address, principal string) error
}

func (c *HTTPSource) token() (string, error) {
	b, err := os.ReadFile(c.TokenFile)
	if err != nil {
		return "", fmt.Errorf("messaging token: %w", err)
	}
	t := strings.TrimSpace(string(b))
	if t == "" {
		return "", errors.New("messaging token file is empty")
	}
	return t, nil
}

func (c *HTTPSource) do(ctx context.Context, method, path string, out any) error {
	tok, err := c.token()
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(c.URL, "/")+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	hc := c.Client
	if hc == nil {
		hc = &http.Client{Timeout: 15 * time.Second}
	}
	resp, err := hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	switch {
	case resp.StatusCode == http.StatusNotFound:
		return ErrNotFound
	case resp.StatusCode/100 != 2:
		return fmt.Errorf("messaging %s %s: %d %s", method, path, resp.StatusCode, clip(strings.TrimSpace(string(body)), 200))
	}
	return json.Unmarshal(body, out)
}

// Whoami implements Source.
func (c *HTTPSource) Whoami(ctx context.Context) (string, error) {
	var w struct {
		Address   string `json:"address"`
		Principal string `json:"principal"`
	}
	if err := c.do(ctx, http.MethodGet, "/v1/whoami", &w); err != nil {
		return "", err
	}
	if w.Address == "" {
		return "", errors.New("whoami: no address bound to this credential")
	}
	if c.Expect != nil {
		if err := c.Expect(w.Address, w.Principal); err != nil {
			return "", err
		}
	}
	return w.Address, nil
}

// Get implements Source.
func (c *HTTPSource) Get(ctx context.Context, id string) (Message, error) {
	var m Message
	err := c.do(ctx, http.MethodGet, "/v1/messages/"+url.PathEscape(id), &m)
	return m, err
}

// Unread implements Source: received messages still queued or held.
func (c *HTTPSource) Unread(ctx context.Context) ([]Message, error) {
	var out []Message
	for _, st := range []string{"queued", "held"} {
		var r struct {
			Messages []Message `json:"messages"`
		}
		if err := c.do(ctx, http.MethodGet, "/v1/messages?direction=received&limit=200&status="+st, &r); err != nil {
			return nil, err
		}
		out = append(out, r.Messages...)
	}
	return out, nil
}

// Alerts implements Source: GET /v1/alerts (SSE), resuming with Last-Event-ID.
func (c *HTTPSource) Alerts(ctx context.Context, after string, fn func(Alert) error) error {
	tok, err := c.token()
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(c.URL, "/")+"/v1/alerts", nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Accept", "text/event-stream")
	if after != "" {
		req.Header.Set("Last-Event-ID", after)
	}
	hc := &http.Client{} // a stream: no overall timeout
	if c.Client != nil {
		hc = &http.Client{Transport: c.Client.Transport}
	}
	resp, err := hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("messaging alerts: %d %s", resp.StatusCode, clip(strings.TrimSpace(string(body)), 200))
	}
	return readSSE(resp.Body, func(id, event, data string) error {
		if event != "alert" {
			return nil
		}
		var a struct {
			ID, From, To, Ref string
		}
		if err := json.Unmarshal([]byte(data), &a); err != nil {
			return fmt.Errorf("alert frame: %w", err)
		}
		return fn(Alert{Seq: id, ID: a.ID, From: a.From, To: a.To, Ref: a.Ref})
	})
}

// readSSE calls fn for each event (id, event name, data) until the stream ends.
func readSSE(r io.Reader, fn func(id, event, data string) error) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	var id, event string
	var data []string
	for sc.Scan() {
		line := sc.Text()
		switch {
		case line == "":
			if len(data) > 0 {
				if err := fn(id, event, strings.Join(data, "\n")); err != nil {
					return err
				}
			}
			id, event, data = "", "", nil
		case strings.HasPrefix(line, ":"):
		case strings.HasPrefix(line, "id:"):
			id = strings.TrimSpace(line[3:])
		case strings.HasPrefix(line, "event:"):
			event = strings.TrimSpace(line[6:])
		case strings.HasPrefix(line, "data:"):
			data = append(data, strings.TrimPrefix(line[5:], " "))
		}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	return io.EOF
}
