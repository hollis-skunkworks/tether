// Package shim keeps an agent alive across seat-host restarts.
//
// The seat host does not run an agent as its own child. It starts `seat-host shim`, which
// runs the agent (its own process group) and owns the agent's stdio. The shim
// listens on a unix socket; the seat host connects to it and speaks ACP through it, line for
// line. Every line the agent writes goes to a journal file before it is forwarded, so when
// the seat host goes away (a deploy, a restart) the agent keeps working and nothing it says
// is lost: the next seat host connects again and asks for the journal from the offset it had
// read to.
//
// Protocol on the socket (newline-delimited JSON):
//   - host → shim, first line: {"shim":"hello","offset":N}. The shim answers
//     {"shim":"hello","pid":<agent pid>,"base":<oldest offset kept>} and then sends every
//     journal line from offset N on (from base if N is older), then the live lines.
//   - host → shim, any time: {"shim":"ack","offset":N}: the host has kept everything before
//     N; the shim may drop it from the journal.
//   - every other host line is written to the agent's stdin.
//   - shim → host, when the agent exits: {"shim":"exited","code":C}; then the shim removes
//     its socket and journal and exits.
//
// One host is connected at a time; a new connection replaces the old one.
package shim

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/hollis-skunkworks/tether/internal/rolling"
)

// Control is a shim protocol line.
type Control struct {
	Shim        string `json:"shim"`
	Offset      int64  `json:"offset,omitempty"`
	PID         int    `json:"pid,omitempty"`
	Base        int64  `json:"base,omitempty"`
	Code        int    `json:"code,omitempty"`
	ControlOnly bool   `json:"control_only,omitempty"`
}

// IsControl reports whether a line is a shim protocol line.
func IsControl(line []byte) (Control, bool) {
	if !bytes.HasPrefix(bytes.TrimSpace(line), []byte(`{"shim":`)) {
		return Control{}, false
	}
	var c Control
	if json.Unmarshal(line, &c) != nil || c.Shim == "" {
		return Control{}, false
	}
	return c, true
}

// compactAt is how much acknowledged journal the shim keeps before rewriting the file.
const compactAt = 8 << 20

// Main runs the shim: `seat-host shim -socket S -journal J [-log L] -- command args...`.
// The agent inherits the shim's environment and working directory.
func Main(args []string) int {
	fs := flag.NewFlagSet("shim", flag.ContinueOnError)
	socket := fs.String("socket", "", "unix socket to listen on")
	journal := fs.String("journal", "", "journal file of the agent's output")
	terminal := fs.Bool("terminal", false, "run the child on a PTY and use terminal control frames")
	logPath := fs.String("log", "", "file for the agent's stderr")
	logMax := fs.Int64("log-max-bytes", rolling.DefaultMaxBytes, "stderr log size cap; negative disables")
	logBackups := fs.Int("log-backups", rolling.DefaultBackups, "stderr log backups")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	cmdArgs := fs.Args()
	if *socket == "" || *journal == "" || len(cmdArgs) == 0 {
		fmt.Fprintln(os.Stderr, "usage: tether shim -socket S -journal J [-log L | -terminal] -- command args...")
		return 2
	}
	s, err := start(*socket, *journal, *logPath, cmdArgs, *logMax, *logBackups, *terminal)
	if err != nil {
		fmt.Fprintln(os.Stderr, "shim:", err)
		return 1
	}
	return s.run()
}

type server struct {
	socket, journalPath string
	cmd                 *exec.Cmd
	stdin               io.WriteCloser
	ln                  net.Listener
	terminal            *os.File
	drained             chan struct{}
	stopping            bool

	mu          sync.Mutex
	journal     *os.File
	base        int64 // offset of the journal file's first byte
	end         int64 // offset after the last byte written
	acked       int64
	client      net.Conn
	controlOnly bool
}

func start(socket, journal, logPath string, args []string, logMax int64, logBackups int, terminal bool) (_ *server, err error) {
	flags := os.O_CREATE | os.O_TRUNC | os.O_RDWR
	if terminal {
		if err := privateTerminalPaths(socket, journal); err != nil {
			return nil, err
		}
		flags = os.O_CREATE | os.O_EXCL | os.O_RDWR
	} else {
		_ = os.Remove(socket)
	}
	ln, err := net.Listen("unix", socket)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			_ = ln.Close()
		}
	}()
	jf, err := os.OpenFile(journal, flags, 0o600)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			_ = jf.Close()
			_ = os.Remove(journal)
		}
	}()

	cmd := exec.Command(args[0], args[1:]...)
	cmd.WaitDelay = 2 * time.Second
	s := &server{socket: socket, journalPath: journal, cmd: cmd, ln: ln, journal: jf}
	if terminal {
		master, err := startTerminal(cmd)
		if err != nil {
			return nil, err
		}
		s.terminal, s.stdin = master, master
		s.drained = make(chan struct{})
		go s.pumpTerminal()
		return s, nil
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if logPath != "" {
		cmd.Stderr = &rolling.Writer{Path: logPath, MaxBytes: logMax, Backups: logBackups}
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		_ = stdout.Close()
		_ = stdin.Close()
		return nil, err
	}
	s.stdin = stdin
	go s.pump(stdout)
	return s, nil
}

// pump journals and forwards the agent's output until it ends.
func (s *server) pump(r io.Reader) {
	br := bufio.NewReaderSize(r, 1<<16)
	for {
		line, err := br.ReadBytes('\n')
		if len(bytes.TrimSpace(line)) > 0 {
			if line[len(line)-1] != '\n' {
				line = append(line, '\n')
			}
			_ = s.publish(line)
		}
		if err != nil {
			return
		}
	}
}

func (s *server) publish(line []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.terminal != nil && s.end-s.base+int64(len(line)) > 64<<20 {
		return errors.New("terminal journal reached its 64 MiB capacity")
	}
	if _, err := s.journal.Write(line); err == nil {
		s.end += int64(len(line))
	} else if s.terminal != nil {
		return err
	}
	if s.client != nil && !s.controlOnly {
		if s.terminal != nil {
			_ = s.client.SetWriteDeadline(time.Now().Add(time.Second))
		}
		if _, err := s.client.Write(line); err != nil {
			_ = s.client.Close()
			s.client = nil
		}
	}
	return nil
}

func (s *server) run() int {
	var signals chan os.Signal
	if s.terminal != nil {
		signals = make(chan os.Signal, 1)
		signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
		defer signal.Stop(signals)
	}
	exited := make(chan int, 1)
	go func() {
		err := s.cmd.Wait()
		code := 0
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			code = ee.ExitCode()
		} else if err != nil {
			code = -1
		}
		exited <- code
	}()
	go s.accept()
	var code int
	select {
	case code = <-exited:
	case <-signals:
		s.mu.Lock()
		if !s.stopping {
			_, _ = s.applyTerminalControl(TerminalFrame{Terminal: "stop"})
		}
		s.mu.Unlock()
		code = <-exited
	}
	_ = s.ln.Close()
	if s.terminal != nil {
		select {
		case <-s.drained:
		case <-time.After(time.Second):
			_ = s.terminal.Close()
			<-s.drained
		}
		_ = s.terminal.Close()
	}
	s.mu.Lock()
	if s.client != nil {
		if s.terminal != nil {
			_ = s.client.SetWriteDeadline(time.Now().Add(time.Second))
		}
		b, _ := json.Marshal(Control{Shim: "exited", Code: code})
		_, _ = s.client.Write(append(b, '\n'))
		_ = s.client.Close()
		s.client = nil
	}
	s.mu.Unlock()
	_ = s.ln.Close()
	_ = os.Remove(s.socket)
	_ = s.journal.Close()
	if s.terminal == nil {
		_ = os.Remove(s.journalPath)
	}
	return 0
}

func (s *server) accept() {
	for {
		c, err := s.ln.Accept()
		if err != nil {
			return
		}
		go s.serve(c)
	}
}

// serve is one host connection: hello, replay, then live lines both ways.
func (s *server) serve(c net.Conn) {
	br := bufio.NewReaderSize(c, 1<<16)
	if s.terminal != nil {
		_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
	}
	first, err := s.readFrame(br)
	if s.terminal != nil {
		_ = c.SetReadDeadline(time.Time{})
	}
	hello, ok := IsControl(first)
	if err != nil || !ok || hello.Shim != "hello" {
		_ = c.Close()
		return
	}
	s.mu.Lock()
	controlOnly := s.terminal != nil && hello.ControlOnly
	if s.terminal != nil && !controlOnly && !s.terminalOffset(max(hello.Offset, s.base)) {
		s.mu.Unlock()
		_ = c.Close()
		return
	}
	if s.client != nil {
		_ = s.client.Close() // a newer host replaces the old one
	}
	if s.terminal != nil {
		_ = c.SetWriteDeadline(time.Now().Add(3 * time.Second))
	}
	from := max(hello.Offset, s.base)
	b, _ := json.Marshal(Control{Shim: "hello", PID: s.cmd.Process.Pid, Base: s.base})
	_, werr := c.Write(append(b, '\n'))
	if werr == nil && !controlOnly && from < s.end {
		_, werr = io.Copy(c, io.NewSectionReader(s.journal, from-s.base, s.end-from))
	}
	if werr != nil {
		s.mu.Unlock()
		_ = c.Close()
		return
	}
	s.client, s.controlOnly = c, controlOnly
	s.mu.Unlock()

	for {
		line, err := s.readFrame(br)
		if (err == nil || s.terminal == nil) && len(bytes.TrimSpace(line)) > 0 {
			if ctl, ok := IsControl(line); ok {
				if ctl.Shim == "ack" {
					s.ack(c, ctl.Offset)
				}
			} else if s.terminal != nil {
				s.terminalControl(c, line)
			} else {
				if line[len(line)-1] != '\n' {
					line = append(line, '\n')
				}
				_, _ = s.stdin.Write(line)
			}
		}
		if err != nil {
			s.mu.Lock()
			if s.client == c {
				s.client = nil
			}
			s.mu.Unlock()
			_ = c.Close()
			return
		}
	}
}

// ack drops acknowledged output from the journal once enough has built up.
func (s *server) ack(client net.Conn, offset int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.terminal != nil && (s.client != client || !s.terminalOffset(offset)) {
		return
	}
	if offset > s.end {
		offset = s.end
	}
	if offset > s.acked {
		s.acked = offset
	}
	if s.acked-s.base < compactAt {
		return
	}
	tail := make([]byte, s.end-s.acked)
	if _, err := s.journal.ReadAt(tail, s.acked-s.base); err != nil && !errors.Is(err, io.EOF) {
		return
	}
	tmp := s.journalPath + ".tmp"
	if err := os.WriteFile(tmp, tail, 0o600); err != nil {
		return
	}
	if err := os.Rename(tmp, s.journalPath); err != nil {
		return
	}
	nf, err := os.OpenFile(s.journalPath, os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return
	}
	_ = s.journal.Close()
	s.journal, s.base = nf, s.acked
}
