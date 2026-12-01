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

// TerminalResult acknowledges a control. BytesWritten can be nonzero with
// an error; an input whose outcome is uncertain must not be retried blindly.
type TerminalResult struct {
	Terminal     string `json:"terminal"`
	BytesWritten int    `json:"bytes_written,omitempty"`
	Error        string `json:"error,omitempty"`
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
	if s.client != client {
		return
	}
	result := TerminalResult{Terminal: "result"}
	var err error
	switch {
	case s.stopping:
		err = errors.New("terminal is stopping")
	default:
		result.BytesWritten, err = s.applyTerminalControl(frame)
	}
	if s.controlOnly {
		if err != nil {
			result.Error = err.Error()
		}
		_ = client.SetWriteDeadline(time.Now().Add(time.Second))
		_ = json.NewEncoder(client).Encode(result)
	}
}

func (s *server) applyTerminalControl(frame TerminalFrame) (int, error) {
	switch frame.Terminal {
	case "input":
		_ = s.terminal.SetWriteDeadline(time.Now().Add(time.Second))
		return s.terminal.Write(frame.Data)
	case "resize":
		if frame.Rows == 0 || frame.Cols == 0 {
			return 0, errors.New("rows and cols must be positive")
		}
		return 0, pty.Setsize(s.terminal, &pty.Winsize{Rows: frame.Rows, Cols: frame.Cols})
	case "interrupt":
		// Write Ctrl-C through the terminal. Its line discipline delivers
		// SIGINT to the foreground process group in normal cooked mode.
		_ = s.terminal.SetWriteDeadline(time.Now().Add(time.Second))
		return s.terminal.Write([]byte{3})
	case "stop":
		s.stopping = true
		err := s.cmd.Process.Signal(syscall.SIGHUP)
		go func() {
			// A program can ignore the hangup. Bound stop without using an
			// unpinned process-group identifier after cmd.Wait returns.
			time.Sleep(2 * time.Second)
			_ = s.cmd.Process.Kill()
		}()
		return 0, err
	default:
		return 0, errors.New("unknown terminal control")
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
