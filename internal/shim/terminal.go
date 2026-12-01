package shim

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"time"

	"github.com/creack/pty"
	"golang.org/x/sys/unix"
)

// TerminalFrame carries PTY data without interpreting escape codes or line endings.
// JSON encodes Data as base64. Output frames use the ordinary shim replay offsets.
type TerminalFrame struct {
	Terminal string `json:"terminal"`
	Data     []byte `json:"data,omitempty"`
	Rows     uint16 `json:"rows,omitempty"`
	Cols     uint16 `json:"cols,omitempty"`
}

func privateTerminalPaths(socket, journal string) error {
	dir := filepath.Dir(socket)
	if !filepath.IsAbs(socket) || !filepath.IsAbs(journal) || filepath.Dir(journal) != dir || socket == journal {
		return errors.New("terminal socket and journal need distinct absolute paths in one private directory")
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode().Perm() != 0o700 {
		return fmt.Errorf("terminal shim directory %s must have mode 0700", dir)
	}
	return nil
}

func startTerminal(cmd *exec.Cmd) (*os.File, error) {
	master, slave, err := pty.Open()
	if err != nil {
		return nil, err
	}
	defer func() { _ = master.Close() }()
	defer func() { _ = slave.Close() }()
	if err := pty.Setsize(master, &pty.Winsize{Rows: 24, Cols: 80}); err != nil {
		return nil, err
	}
	// Go assigns a poll descriptor when NewFile sees a nonblocking fd.
	// This makes a blocked terminal read interruptible and writes bounded.
	raw, err := master.SyscallConn()
	if err != nil {
		return nil, err
	}
	var fd int
	if controlErr := raw.Control(func(masterFD uintptr) {
		fd, err = unix.FcntlInt(masterFD, unix.F_DUPFD_CLOEXEC, 0)
	}); controlErr != nil {
		return nil, controlErr
	}
	if err != nil {
		return nil, err
	}
	if err := unix.SetNonblock(fd, true); err != nil {
		_ = unix.Close(fd)
		return nil, err
	}
	terminal := os.NewFile(uintptr(fd), master.Name())
	cmd.Stdin, cmd.Stdout, cmd.Stderr = slave, slave, slave
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true, Setctty: true}
	if err := cmd.Start(); err != nil {
		_ = terminal.Close()
		return nil, err
	}
	return terminal, nil
}

func (s *server) readFrame(reader *bufio.Reader) ([]byte, error) {
	if s.terminal != nil {
		return reader.ReadSlice('\n')
	}
	return reader.ReadBytes('\n')
}

func (s *server) pumpTerminal() {
	defer close(s.drained)
	chunk := make([]byte, 16<<10)
	for {
		n, err := s.terminal.Read(chunk)
		if n > 0 {
			frame, _ := json.Marshal(TerminalFrame{Terminal: "output", Data: chunk[:n]})
			if err := s.publish(append(frame, '\n')); err != nil {
				_, _ = fmt.Fprintln(os.Stderr, "terminal shim:", err)
				_ = s.cmd.Process.Kill()
				return
			}
		}
		if err != nil {
			return
		}
	}
}

func (s *server) terminalControl(client net.Conn, line []byte) {
	var frame TerminalFrame
	if json.Unmarshal(line, &frame) != nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.client != client || s.stopping {
		return
	}
	switch frame.Terminal {
	case "input":
		_ = s.terminal.SetWriteDeadline(time.Now().Add(time.Second))
		_, _ = s.terminal.Write(frame.Data)
	case "resize":
		if frame.Rows != 0 && frame.Cols != 0 {
			_ = pty.Setsize(s.terminal, &pty.Winsize{Rows: frame.Rows, Cols: frame.Cols})
		}
	case "interrupt":
		_ = s.cmd.Process.Signal(syscall.SIGINT)
	case "stop":
		s.stopping = true
		_ = s.cmd.Process.Signal(syscall.SIGHUP)
		go func() {
			// A program can ignore the hangup. Bound stop without using an
			// unpinned process-group identifier after cmd.Wait returns.
			time.Sleep(2 * time.Second)
			_ = s.cmd.Process.Kill()
		}()
	}
}

// terminalOffset checks a frame boundary with s.mu held.
func (s *server) terminalOffset(offset int64) bool {
	if offset == s.base {
		return true
	}
	if offset < s.base || offset > s.end {
		return false
	}
	var newline [1]byte
	_, err := s.journal.ReadAt(newline[:], offset-s.base-1)
	return err == nil && newline[0] == '\n'
}
