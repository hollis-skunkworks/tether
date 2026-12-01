package shim

import (
	"bufio"
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestTerminalShimChild(t *testing.T) {
	if os.Getenv("TETHER_TERMINAL_SHIM_FIXTURE") != "1" {
		return
	}
	for i, arg := range os.Args {
		if arg == "--" {
			os.Exit(Main(os.Args[i+1:]))
		}
	}
	os.Exit(2)
}

func TestTerminalReattachAndResize(t *testing.T) {
	dir, err := os.MkdirTemp("", "tether-tty-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	socket := filepath.Join(dir, "tty.sock")
	journal := filepath.Join(dir, "tty.journal")
	cmd := exec.Command(os.Args[0], "-test.run=^TestTerminalShimChild$", "--",
		"-terminal", "-socket", socket, "-journal", journal, "--",
		"/bin/sh", "-c", "stty -echo; printf 'ready\\n'; while IFS= read -r command; do case \"$command\" in size) stty size;; later) sleep .2; printf 'replayed\\n';; quit) exit 0;; esac; done")
	cmd.Env = append(os.Environ(), "TETHER_TERMINAL_SHIM_FIXTURE=1")
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
	})

	send := func(conn net.Conn, value any) {
		t.Helper()
		if err := json.NewEncoder(conn).Encode(value); err != nil {
			t.Fatal(err)
		}
	}
	attach := func(offset int64) (net.Conn, *bufio.Reader, Control) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		var conn net.Conn
		for {
			conn, err = net.DialTimeout("unix", socket, time.Second)
			if err == nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal(err)
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Cleanup(func() { _ = conn.Close() })
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
		send(conn, Control{Shim: "hello", Offset: offset})
		reader := bufio.NewReader(conn)
		line, err := reader.ReadBytes('\n')
		if err != nil {
			t.Fatal(err)
		}
		result, ok := IsControl(line)
		if !ok || result.Shim != "hello" || result.PID < 1 {
			t.Fatalf("bad terminal hello: %s", line)
		}
		return conn, reader, result
	}
	readUntil := func(reader *bufio.Reader, text string) int64 {
		t.Helper()
		var offset int64
		var output strings.Builder
		for !strings.Contains(output.String(), text) {
			line, err := reader.ReadBytes('\n')
			if err != nil {
				t.Fatal(err)
			}
			var frame TerminalFrame
			if err := json.Unmarshal(line, &frame); err != nil || frame.Terminal != "output" {
				t.Fatalf("bad terminal output: %s", line)
			}
			offset += int64(len(line))
			output.Write(frame.Data)
		}
		return offset
	}

	first, reader, hello := attach(0)
	offset := readUntil(reader, "ready")
	send(first, TerminalFrame{Terminal: "resize", Rows: 31, Cols: 91})
	send(first, TerminalFrame{Terminal: "input", Data: []byte("size\n")})
	offset += readUntil(reader, "31 91")
	send(first, TerminalFrame{Terminal: "input", Data: []byte("later\n")})
	_ = first.Close()
	replayDeadline := time.Now().Add(5 * time.Second)
	for {
		data, err := os.ReadFile(journal)
		if err != nil {
			t.Fatal(err)
		}
		if int64(len(data)) > offset {
			break
		}
		if time.Now().After(replayDeadline) {
			t.Fatal("PTY output was not journaled while the controller was detached")
		}
		time.Sleep(10 * time.Millisecond)
	}
	second, reader, reattached := attach(offset)
	if reattached.PID != hello.PID {
		t.Fatalf("reattached to pid %d, want %d", reattached.PID, hello.PID)
	}
	readUntil(reader, "replayed")
	send(second, TerminalFrame{Terminal: "input", Data: []byte("quit\n")})
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("terminal shim did not exit after its child")
	}
	data, err := os.ReadFile(journal)
	if err != nil || len(data) == 0 {
		t.Fatalf("terminal journal was not retained: %v", err)
	}
}
