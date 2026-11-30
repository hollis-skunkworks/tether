// Command seat-host runs agent seats over ACP and serves them on the
// libs/agent/chat wire. See README.md.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"strings"
	"syscall"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
	"github.com/hollis-labs/libs/agent/chat/sqlitestore"

	"github.com/hollis-skunkworks/seat-host/internal/host"
	"github.com/hollis-skunkworks/seat-host/internal/shim"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "shim" {
		os.Exit(shim.Main(os.Args[2:]))
	}
	addr := flag.String("addr", "127.0.0.1:8790", "listen address")
	bootRoot := flag.String("boot-root", "/srv/data/agent-system/boot", "directory of rendered seat boot dirs")
	root := flag.String("root", "/srv/data/agent-system/seat-host", "data root (data/, telemetry/, logs/)")
	claude := flag.String("claude-acp", "", "path to the claude-agent-acp binary (adapter \"claude\")")
	var more adapterFlags
	flag.Var(&more, "adapter", "another ACP adapter, as name=command args… (repeatable), e.g. codex=\"/usr/bin/node /opt/codex-acp/dist/index.js\"")
	tokenFile := flag.String("token-file", "", "file holding the bearer token clients must send (empty: no auth)")
	surfaceMCP := flag.String("surface-mcp", "", "the Surface app's MCP endpoint (e.g. http://127.0.0.1:8190/mcp); grants every session cards and cite plus its seat's surface_tools")
	surfaceName := flag.String("surface-name", "surface", "the MCP server name the agents see for the Surface app")
	maxConcurrent := flag.Int("max-concurrent", 10, "live sessions a concurrent seat may have (overrides launch.json max_sessions; 0: use launch.json)")
	outlive := flag.Bool("agents-outlive-host", true, "run each agent under a shim so it keeps running while the host restarts (Linux with systemd-run: outside the host's service cgroup)")
	logMax := flag.Int64("log-max-bytes", 10<<20, "stderr log cap in bytes; negative disables rotation")
	logBackups := flag.Int("log-backups", 3, "rotated stderr logs per session; negative keeps none")
	telemetryAge := flag.Duration("telemetry-compress-after", 7*24*time.Hour, "compress older telemetry, preserving history; negative disables")
	stallAfter := flag.Duration("stall-after", 2*time.Minute, "silence before reporting a stalled run")
	stallCancel := flag.Duration("stall-cancel-after", 0, "silence before cancellation; 0 disables")
	stallRestart := flag.Duration("stall-restart-after", 0, "grace after stall cancellation before restarting an unresponsive agent; 0 disables")
	instance := flag.String("instance", "", "this host's instance name for seat messaging between hosts (seat@instance); empty: federation off. Peers are read from <root>/data/peers.json")
	peerAddr := flag.String("peer-addr", "", "listen address for the peer-only routes (e.g. a tailnet IP:port); needs -instance. Empty: no peer listener")
	flag.Parse()
	if err := checkPeerFlags(*instance, *peerAddr); err != nil {
		slog.New(slog.NewTextHandler(os.Stderr, nil)).Error("seat-host", "err", err)
		os.Exit(2)
	}

	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	var shimCmd, launcher []string
	if *outlive {
		self, err := os.Executable()
		if err != nil {
			log.Error("seat-host", "err", err)
			os.Exit(1)
		}
		shimCmd = []string{self, "shim"}
		if runtime.GOOS == "linux" {
			if p, err := exec.LookPath("systemd-run"); err == nil && os.Getenv("XDG_RUNTIME_DIR") != "" {
				// A scope of its own, so stopping the host's service does not stop the agents.
				launcher = []string{p, "--user", "--scope", "--quiet", "--collect"}
			}
		}
	}
	if err := run(log, *addr, *bootRoot, *root, *claude, more, *tokenFile, *surfaceMCP, *surfaceName, shimCmd, launcher, *maxConcurrent, host.Config{LogMaxBytes: *logMax, LogBackups: *logBackups, TelemetryCompressAfter: *telemetryAge, StallAfter: *stallAfter, StallCancelAfter: *stallCancel, StallRestartAfter: *stallRestart, Instance: *instance}, *peerAddr); err != nil {
		log.Error("seat-host", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger, addr, bootRoot, root, claude string, more adapterFlags, tokenFile, surfaceMCP, surfaceName string, shimCmd, launcher []string, maxConcurrent int, reliability host.Config, peerAddr string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	adapters := map[string][]string{}
	if claude != "" {
		adapters["claude"] = []string{claude}
	}
	for name, cmd := range more {
		adapters[name] = cmd
	}
	h, err := host.New(host.Config{BootRoot: bootRoot, Root: root, Adapters: adapters, Logger: log,
		SurfaceMCP: surfaceMCP, SurfaceName: surfaceName, SelfURL: "http://" + addr,
		Shim: shimCmd, ShimLauncher: launcher, MaxConcurrent: maxConcurrent,
		LogMaxBytes: reliability.LogMaxBytes, LogBackups: reliability.LogBackups, TelemetryCompressAfter: reliability.TelemetryCompressAfter,
		StallAfter: reliability.StallAfter, StallCancelAfter: reliability.StallCancelAfter, StallRestartAfter: reliability.StallRestartAfter,
		Instance: reliability.Instance})
	if err != nil {
		return err
	}
	st, err := sqlitestore.Open(ctx, root+"/data/chat.db")
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()
	svc, err := chat.NewService(chat.Config{Agents: h.Agents, Log: st, Control: h.Control(st), Logger: log, Grants: h})
	if err != nil {
		return err
	}
	h.SetHistoryLog(st)
	h.SetService(svc)
	// One owner; the bearer token (when set) is the boundary.
	ch, err := chat.NewHandler(svc, func(context.Context, string, chat.Permission) error { return nil })
	if err != nil {
		return err
	}
	token := ""
	if tokenFile != "" {
		b, err := os.ReadFile(tokenFile)
		if err != nil {
			return err
		}
		token = strings.TrimSpace(string(b))
	}

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: h.Handler(ch, token), ReadHeaderTimeout: 10 * time.Second}
	log.Info("seat-host listening", "addr", ln.Addr().String(), "boot_root", bootRoot, "root", root, "version", host.Version, "auth", token != "")
	failed := make(chan error, 2)
	go func() { failed <- srv.Serve(ln) }()
	// The peer listener serves only the peer routes, with the peers' own tokens; the owner's
	// routes and token stay on -addr.
	var peerSrv *http.Server
	if peerAddr != "" {
		pln, err := net.Listen("tcp", peerAddr)
		if err != nil {
			_ = srv.Close()
			return err
		}
		peerSrv = &http.Server{Handler: h.PeerHandler(), ReadHeaderTimeout: 10 * time.Second}
		log.Info("seat-host peer listener", "addr", pln.Addr().String(), "instance", reliability.Instance, "peers", h.Federation().Instances())
		go func() { failed <- peerSrv.Serve(pln) }()
	}
	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	shut, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	h.BeginShutdown() // agents under shims keep running; their turns are picked up after
	_ = svc.Close(shut)
	_ = srv.Close()
	if peerSrv != nil {
		_ = peerSrv.Close()
	}
	h.Shutdown()
	if err := ctx.Err(); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}

// checkPeerFlags: a peer listener without an instance name would accept peers' messages with no
// name for this host, so it is refused at start.
func checkPeerFlags(instance, peerAddr string) error {
	if peerAddr != "" && instance == "" {
		return errors.New("-peer-addr needs -instance")
	}
	return nil
}

// adapterFlags is the repeatable -adapter name=command flag.
type adapterFlags map[string][]string

func (a *adapterFlags) String() string { return fmt.Sprint(map[string][]string(*a)) }

func (a *adapterFlags) Set(v string) error {
	name, cmd, ok := strings.Cut(v, "=")
	fields := strings.Fields(cmd)
	if !ok || strings.TrimSpace(name) == "" || len(fields) == 0 {
		return fmt.Errorf("-adapter wants name=command args…, got %q", v)
	}
	if *a == nil {
		*a = adapterFlags{}
	}
	(*a)[strings.TrimSpace(name)] = fields
	return nil
}
