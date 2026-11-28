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
	"github.com/hollis-skunkworks/seat-host/internal/rolling"
	"io"
	"net"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"time"
)

// Control is a shim protocol line.
type Control struct {
	Shim   string `json:"shim"`
	Offset int64  `json:"offset,omitempty"`
	PID    int    `json:"pid,omitempty"`
	Base   int64  `json:"base,omitempty"`
	Code   int    `json:"code,omitempty"`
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
	logPath := fs.String("log", "", "file for the agent's stderr")
	logMax := fs.Int64("log-max-bytes", rolling.DefaultMaxBytes, "stderr log size cap; negative disables")
	logBackups := fs.Int("log-backups", rolling.DefaultBackups, "stderr log backups")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	cmdArgs := fs.Args()
	if *socket == "" || *journal == "" || len(cmdArgs) == 0 {
		fmt.Fprintln(os.Stderr, "usage: seat-host shim -socket S -journal J [-log L] -- command args...")
		return 2
	}
	s, err := start(*socket, *journal, *logPath, cmdArgs, *logMax, *logBackups)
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

	mu      sync.Mutex
	journal *os.File
	base    int64 // offset of the journal file's first byte
	end     int64 // offset after the last byte written
	acked   int64
	client  net.Conn
}

func start(socket, journal, logPath string, args []string, logMax int64, logBackups int) (*server, error) {
	_ = os.Remove(socket)
	ln, err := net.Listen("unix", socket)
	if err != nil {
		return nil, err
	}
	jf, err := os.OpenFile(journal, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o600)
	if err != nil {
		_ = ln.Close()
		return nil, err
	}
	cmd := exec.Command(args[0], args[1:]...)
	cmd.WaitDelay = 2 * time.Second // bound stderr draining after the agent exits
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
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		_ = ln.Close()
		_ = jf.Close()
		return nil, err
	}
	s := &server{socket: socket, journalPath: journal, cmd: cmd, stdin: stdin, ln: ln, journal: jf}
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
			s.mu.Lock()
			if _, werr := s.journal.Write(line); werr == nil {
				s.end += int64(len(line))
			}
			if s.client != nil {
				if _, werr := s.client.Write(line); werr != nil {
					_ = s.client.Close()
					s.client = nil
				}
			}
			s.mu.Unlock()
		}
		if err != nil {
			return
		}
	}
}

func (s *server) run() int {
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
	code := <-exited
	s.mu.Lock()
	if s.client != nil {
		b, _ := json.Marshal(Control{Shim: "exited", Code: code})
		_, _ = s.client.Write(append(b, '\n'))
		_ = s.client.Close()
	}
	s.mu.Unlock()
	_ = s.ln.Close()
	_ = os.Remove(s.socket)
	_ = s.journal.Close()
	_ = os.Remove(s.journalPath)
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
	first, err := br.ReadBytes('\n')
	hello, ok := IsControl(first)
	if err != nil || !ok || hello.Shim != "hello" {
		_ = c.Close()
		return
	}
	s.mu.Lock()
	if s.client != nil {
		_ = s.client.Close() // a newer host replaces the old one
	}
	from := max(hello.Offset, s.base)
	b, _ := json.Marshal(Control{Shim: "hello", PID: s.cmd.Process.Pid, Base: s.base})
	_, werr := c.Write(append(b, '\n'))
	if werr == nil && from < s.end {
		_, werr = io.Copy(c, io.NewSectionReader(s.journal, from-s.base, s.end-from))
	}
	if werr != nil {
		s.mu.Unlock()
		_ = c.Close()
		return
	}
	s.client = c
	s.mu.Unlock()

	for {
		line, err := br.ReadBytes('\n')
		if len(bytes.TrimSpace(line)) > 0 {
			if ctl, ok := IsControl(line); ok {
				if ctl.Shim == "ack" {
					s.ack(ctl.Offset)
				}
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
func (s *server) ack(offset int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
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
