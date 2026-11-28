// Package acp is a small Agent Client Protocol (v1) client connection: one
// agent subprocess spoken to over newline-delimited JSON-RPC 2.0 on stdio.
//
// It does the framing, request/response matching and process lifetime only.
// Everything an agent sends that is not a response to one of our requests
// (notifications and agent→client requests) goes to the Handler, raw line
// included, so a caller can feed it to a chatstream decoder unchanged.
package acp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os/exec"
	"strconv"
	"sync"
	"syscall"
	"time"
)

// Message is one JSON-RPC 2.0 message in either direction.
type Message struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *RPCError       `json:"error,omitempty"`
}

// HasID reports whether the message carries a non-null id.
func (m *Message) HasID() bool { return len(m.ID) > 0 && string(m.ID) != "null" }

// RPCError is a JSON-RPC error object.
type RPCError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

func (e *RPCError) Error() string { return fmt.Sprintf("acp: rpc error %d: %s", e.Code, e.Message) }

// Response is a response to one of our requests, with the line it came on.
type Response struct {
	Msg *Message
	Raw []byte
}

// Handler receives every notification and agent→client request, with its raw
// line. It runs on the reader goroutine: do not block in it.
type Handler func(m *Message, raw []byte)

// Spec is how to start the agent.
type Spec struct {
	Command []string
	Dir     string
	Env     []string
	Stderr  io.Writer
	// Tap, when set, sees every line in both directions ("<" from the agent,
	// ">" to it). For debugging; it runs synchronously.
	Tap func(dir string, line []byte)
}

// Conn is a running agent: a child process (Start), or one a shim runs that survives this
// process (Dial).
type Conn struct {
	cmd   *exec.Cmd // nil for a shim
	stdin io.WriteCloser
	tap   func(string, []byte)
	pid   int

	// shim only
	sock     net.Conn
	offset   int64 // journal offset read to
	exited   bool
	code     int
	detached bool
	orphan   Handler

	wmu sync.Mutex

	mu      sync.Mutex
	nextID  int64
	pending map[int64]chan Response
	handler Handler

	done chan struct{}
	err  error // set before done closes
}

// Start launches the agent process. The handler may be nil and set later.
func Start(spec Spec, h Handler) (*Conn, error) {
	if len(spec.Command) == 0 {
		return nil, errors.New("acp: empty command")
	}
	cmd := exec.Command(spec.Command[0], spec.Command[1:]...)
	cmd.Dir, cmd.Env, cmd.Stderr = spec.Dir, spec.Env, spec.Stderr
	// A tool descendant may retain stderr after the agent exits. Bound draining
	// the rotating writer pipe so process shutdown still completes.
	cmd.WaitDelay = 2 * time.Second
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("acp: start %s: %w", spec.Command[0], err)
	}
	c := &Conn{cmd: cmd, stdin: stdin, tap: spec.Tap, pid: cmd.Process.Pid, pending: map[int64]chan Response{}, handler: h, done: make(chan struct{})}
	go c.read(stdout)
	return c, nil
}

// shimLine is a line of the shim protocol; "shim" must come first (package shim tells its
// lines from the agent's by that prefix).
type shimLine struct {
	Shim   string `json:"shim"`
	Offset int64  `json:"offset"`
}

// ErrDetached ends a Conn this process let go of with Detach: the agent goes on under its shim.
var ErrDetached = errors.New("acp: detached from the agent's shim")

// Dial connects to an agent a shim runs (package shim), reading its output from journal
// offset `from` on (0: from the start). The handler may be nil and set later.
func Dial(socket string, from int64, h, orphan Handler, tap func(string, []byte)) (*Conn, error) {
	sc, err := net.DialTimeout("unix", socket, 5*time.Second)
	if err != nil {
		return nil, fmt.Errorf("acp: dial shim: %w", err)
	}
	hello, _ := json.Marshal(shimLine{Shim: "hello", Offset: from})
	if _, err := sc.Write(append(hello, '\n')); err != nil {
		_ = sc.Close()
		return nil, fmt.Errorf("acp: shim hello: %w", err)
	}
	br := bufio.NewReaderSize(sc, 1<<16)
	_ = sc.SetReadDeadline(time.Now().Add(5 * time.Second))
	first, err := br.ReadBytes('\n')
	_ = sc.SetReadDeadline(time.Time{})
	var ans struct {
		Shim string `json:"shim"`
		PID  int    `json:"pid"`
		Base int64  `json:"base"`
	}
	if err != nil || json.Unmarshal(first, &ans) != nil || ans.Shim != "hello" {
		_ = sc.Close()
		return nil, fmt.Errorf("acp: shim did not answer hello: %v", err)
	}
	c := &Conn{stdin: sc, sock: sc, tap: tap, pid: ans.PID, offset: max(from, ans.Base),
		pending: map[int64]chan Response{}, handler: h, orphan: orphan, done: make(chan struct{})}
	go c.read(br)
	return c, nil
}

// SetOrphanHandler receives responses to requests this Conn did not send: after a Dial, the
// answer to a request the previous seat host sent before it went away.
func (c *Conn) SetOrphanHandler(h Handler) { c.mu.Lock(); c.orphan = h; c.mu.Unlock() }

// Offset is how far into the shim's journal this Conn has read (0 for a child process).
func (c *Conn) Offset() int64 { c.mu.Lock(); defer c.mu.Unlock(); return c.offset }

// Ack tells the shim everything before offset is kept and may leave its journal.
func (c *Conn) Ack(offset int64) {
	if c.sock == nil {
		return
	}
	b, _ := json.Marshal(shimLine{Shim: "ack", Offset: offset})
	c.wmu.Lock()
	defer c.wmu.Unlock()
	_, _ = c.sock.Write(append(b, '\n'))
}

// Shimmed reports whether the agent runs under a shim (and so outlives this process).
func (c *Conn) Shimmed() bool { return c.sock != nil }

// Detach lets go of a shim's agent without stopping it. A child process is unaffected.
func (c *Conn) Detach() {
	if c.sock == nil {
		return
	}
	c.mu.Lock()
	c.detached = true
	c.mu.Unlock()
	_ = c.sock.Close()
	<-c.done
}

// SetHandler replaces the handler.
func (c *Conn) SetHandler(h Handler) { c.mu.Lock(); c.handler = h; c.mu.Unlock() }

// Done is closed when the process has exited; Err then says why.
func (c *Conn) Done() <-chan struct{} { return c.done }

// Err is the reason the connection ended (nil while running).
func (c *Conn) Err() error {
	select {
	case <-c.done:
		return c.err
	default:
		return nil
	}
}

// PID is the agent's process id.
func (c *Conn) PID() int { return c.pid }

func (c *Conn) read(r io.Reader) {
	br, ok := r.(*bufio.Reader)
	if !ok {
		br = bufio.NewReaderSize(r, 1<<16)
	}
	for {
		line, err := br.ReadBytes('\n')
		if len(bytes.TrimSpace(line)) > 0 {
			if c.sock != nil && bytes.HasPrefix(line, []byte(`{"shim":`)) {
				var ctl struct {
					Shim string `json:"shim"`
					Code int    `json:"code"`
				}
				if json.Unmarshal(line, &ctl) == nil && ctl.Shim == "exited" {
					c.mu.Lock()
					c.exited, c.code = true, ctl.Code
					c.mu.Unlock()
				}
			} else {
				if c.sock != nil {
					c.mu.Lock()
					c.offset += int64(len(line))
					c.mu.Unlock()
				}
				c.dispatch(bytes.TrimRight(line, "\r\n"))
			}
		}
		if err != nil {
			break
		}
	}
	var werr error
	if c.cmd != nil {
		werr = c.cmd.Wait()
		if werr == nil {
			werr = errors.New("acp: agent exited")
		} else {
			werr = fmt.Errorf("acp: agent exited: %w", werr)
		}
	}
	c.mu.Lock()
	if c.cmd == nil {
		switch {
		case c.exited:
			werr = fmt.Errorf("acp: agent exited: code %d", c.code)
		case c.detached:
			werr = ErrDetached
		default:
			werr = errors.New("acp: lost the connection to the agent's shim")
		}
	}
	c.err = werr
	for id, ch := range c.pending {
		close(ch)
		delete(c.pending, id)
	}
	c.mu.Unlock()
	close(c.done)
}

func (c *Conn) dispatch(line []byte) {
	if c.tap != nil {
		c.tap("<", line)
	}
	var m Message
	if json.Unmarshal(line, &m) != nil {
		return
	}
	if m.Method == "" && m.HasID() { // a response to us
		id, err := strconv.ParseInt(string(m.ID), 10, 64)
		if err != nil {
			return
		}
		c.mu.Lock()
		ch := c.pending[id]
		delete(c.pending, id)
		orphan := c.orphan
		c.mu.Unlock()
		if ch != nil {
			ch <- Response{Msg: &m, Raw: append([]byte(nil), line...)}
			close(ch)
		} else if orphan != nil {
			orphan(&m, append([]byte(nil), line...))
		}
		return
	}
	c.mu.Lock()
	h := c.handler
	c.mu.Unlock()
	if h != nil {
		h(&m, append([]byte(nil), line...))
	}
}

func (c *Conn) write(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if c.tap != nil {
		c.tap(">", b)
	}
	c.wmu.Lock()
	defer c.wmu.Unlock()
	select {
	case <-c.done:
		return c.err
	default:
	}
	_, err = c.stdin.Write(append(b, '\n'))
	return err
}

// Send issues a request and returns the channel its response arrives on. The
// channel is closed without a value if the agent exits first.
func (c *Conn) Send(method string, params any) (int64, <-chan Response, error) {
	c.mu.Lock()
	c.nextID++
	id := c.nextID
	ch := make(chan Response, 1)
	c.pending[id] = ch
	c.mu.Unlock()
	err := c.write(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params})
	if err != nil {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
		return 0, nil, err
	}
	return id, ch, nil
}

// Call sends a request and waits for its result, decoding it into out (which
// may be nil).
func (c *Conn) Call(ctx context.Context, method string, params, out any) (json.RawMessage, error) {
	_, ch, err := c.Send(method, params)
	if err != nil {
		return nil, err
	}
	select {
	case r, ok := <-ch:
		if !ok {
			return nil, c.Err()
		}
		if r.Msg.Error != nil {
			return nil, r.Msg.Error
		}
		if out != nil && len(r.Msg.Result) > 0 {
			if err := json.Unmarshal(r.Msg.Result, out); err != nil {
				return r.Msg.Result, fmt.Errorf("acp: %s result: %w", method, err)
			}
		}
		return r.Msg.Result, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.done:
		return nil, c.err
	}
}

// Notify sends a notification.
func (c *Conn) Notify(method string, params any) error {
	return c.write(map[string]any{"jsonrpc": "2.0", "method": method, "params": params})
}

// Respond answers an agent→client request.
func (c *Conn) Respond(id json.RawMessage, result any) error {
	return c.write(map[string]any{"jsonrpc": "2.0", "id": id, "result": result})
}

// RespondError answers an agent→client request with an error.
func (c *Conn) RespondError(id json.RawMessage, code int, msg string) error {
	return c.write(map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": code, "message": msg}})
}

// Close ends the agent: stdin is closed (a child), then SIGTERM to its process group, then
// SIGKILL after grace. Under a shim, the shim then removes itself.
func (c *Conn) Close(grace time.Duration) {
	if c.sock == nil {
		_ = c.stdin.Close()
		select {
		case <-c.done:
			return
		case <-time.After(200 * time.Millisecond):
		}
	}
	pgid := -c.pid
	_ = syscall.Kill(pgid, syscall.SIGTERM)
	select {
	case <-c.done:
	case <-time.After(grace):
		_ = syscall.Kill(pgid, syscall.SIGKILL)
		<-c.done
	}
}
