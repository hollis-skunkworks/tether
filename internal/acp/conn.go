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

// Conn is a running agent.
type Conn struct {
	cmd   *exec.Cmd
	stdin io.WriteCloser
	tap   func(string, []byte)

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
	c := &Conn{cmd: cmd, stdin: stdin, tap: spec.Tap, pending: map[int64]chan Response{}, handler: h, done: make(chan struct{})}
	go c.read(stdout)
	return c, nil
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
func (c *Conn) PID() int { return c.cmd.Process.Pid }

func (c *Conn) read(r io.Reader) {
	br := bufio.NewReaderSize(r, 1<<16)
	for {
		line, err := br.ReadBytes('\n')
		if len(bytes.TrimSpace(line)) > 0 {
			c.dispatch(bytes.TrimRight(line, "\r\n"))
		}
		if err != nil {
			break
		}
	}
	werr := c.cmd.Wait()
	c.mu.Lock()
	if werr == nil {
		werr = errors.New("acp: agent exited")
	} else {
		werr = fmt.Errorf("acp: agent exited: %w", werr)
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
		c.mu.Unlock()
		if ch != nil {
			ch <- Response{Msg: &m, Raw: append([]byte(nil), line...)}
			close(ch)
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

// Close ends the agent: stdin is closed, then SIGTERM to its process group,
// then SIGKILL after grace.
func (c *Conn) Close(grace time.Duration) {
	_ = c.stdin.Close()
	select {
	case <-c.done:
		return
	case <-time.After(200 * time.Millisecond):
	}
	pgid := -c.cmd.Process.Pid
	_ = syscall.Kill(pgid, syscall.SIGTERM)
	select {
	case <-c.done:
	case <-time.After(grace):
		_ = syscall.Kill(pgid, syscall.SIGKILL)
		<-c.done
	}
}
