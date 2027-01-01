// Command tether hosts agent sessions over ACP and serves the agent/chat wire.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	chat "github.com/hollis-labs/libs/agent/chat"
	"github.com/hollis-labs/libs/agent/chat/sqlitestore"
	"github.com/hollis-labs/substrate/boot"
	"github.com/hollis-labs/substrate/module"
	"github.com/hollis-labs/substrate/modules/auth"
	"github.com/hollis-labs/substrate/modules/cli"
	"github.com/hollis-labs/substrate/modules/database"
	"github.com/hollis-labs/substrate/modules/httphost"
	"github.com/hollis-labs/substrate/modules/identity"
	"github.com/spf13/cobra"

	"github.com/hollis-skunkworks/tether/internal/attach"
	"github.com/hollis-skunkworks/tether/internal/eventsrelay"
	"github.com/hollis-skunkworks/tether/internal/host"
	"github.com/hollis-skunkworks/tether/internal/lifecycle"
	"github.com/hollis-skunkworks/tether/internal/shim"
	"github.com/hollis-skunkworks/tether/internal/terminalhost"
	"github.com/hollis-skunkworks/tether/internal/workspace"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "shim" {
		os.Exit(shim.Main(os.Args[2:]))
	}
	// Manual local attach (CW-20261218-0056): no host and no Substrate config, only ops_actor settings.
	if len(os.Args) > 1 && os.Args[1] == "attach" {
		os.Exit(attach.Main(os.Args[2:], os.Stdout, os.Stderr))
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		slog.Error("tether", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) (err error) {
	rt, err := boot.Start(ctx, substrateApp, substrateModules, substrateConfigJSON)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, rt.Stop(context.Background())) }()
	root := cli.Root(rt.App)
	root.RunE = func(cmd *cobra.Command, _ []string) error { return serve(cmd.Context(), rt.App) }
	root.AddCommand(&cobra.Command{
		Use:  "serve",
		Args: cobra.NoArgs,
		RunE: root.RunE,
	})
	return root.ExecuteContext(ctx)
}

type settings struct {
	CodexPath     string              `json:"codex_path"`
	Catalog       string              `json:"install_catalog"`
	ProxyKey      string              `json:"proxy_key_file"`
	BootRoot      string              `json:"boot_root"`
	Root          string              `json:"root"`
	Owner         string              `json:"owner"`
	Adapters      map[string][]string `json:"adapters"`
	ProxyURL      string              `json:"proxy_url"`
	ProxyName     string              `json:"proxy_name"`
	PublicURL     string              `json:"public_url"`
	Outlive       bool                `json:"agents_outlive_host"`
	ShimDir       string              `json:"shim_dir"`
	MaxConcurrent int                 `json:"max_concurrent"`
	// approvals: "allow" (default) answers permission requests with allow and logs them, refusing the
	// hard floor; "ask" sends every request the floor does not refuse to the approvals queue.
	// DefaultMCP is this machine's tool set for created agents, in .mcp.json shape.
	DefaultMCP string `json:"default_mcp"`
	// SessionMCP is the trusted .mcp.json for launched sessions that ask for runtime.mcp_config
	// "session" (docs/engine.md): servers that authenticate as the session, never as a seat.
	SessionMCP string           `json:"session_mcp"`
	Approvals  string           `json:"approvals"`
	AskSeats   []string         `json:"ask_seats"`
	Floor      host.FloorConfig `json:"floor"`

	// Session engine (docs/engine.md).
	Admission            host.Admission                  `json:"admission"`
	SeatWorkspaces       string                          `json:"seat_workspaces"`
	SeatWorkspaceExclude []string                        `json:"seat_workspace_exclude"`
	AgyLoginDir          string                          `json:"agy_login_dir"`
	RuntimeSeeds         map[string][]workspace.SeedFile `json:"runtime_seeds"`
	WorkspaceRoot        string                          `json:"workspace_root"`
	StagingRoot          string                          `json:"staging_root"`
	Journal              journalSettings                 `json:"journal"`
	EventsRelay          *relaySettings                  `json:"events_relay"`
	// WorkspaceFactRoots are the absolute directories whose prepared sources the presence route
	// GET /presence/v1/workspaces reports on. Empty (default): the route answers 404 not_configured.
	WorkspaceFactRoots []string `json:"workspace_fact_roots"`
	// LaunchGrants let one authenticated principal read or control sessions another launched
	// (docs/launch-api.md, Isolation). Empty (default): each launcher sees only its own sessions.
	LaunchGrants []host.LaunchGrant `json:"launch_grants"`
	// ConsumerGuard keeps each consumer (X-Tether-Consumer) to its own sessions: off (default), log
	// (record what enforce would refuse), filter (refuse unstamped opens, filter lists by header) or
	// enforce. Policy, not security (docs/launch-api.md).
	ConsumerGuard     string `json:"consumer_guard"`
	LifecycleConsumer string `json:"lifecycle_consumer"`
	// ConsumerByPrincipal maps an authenticated principal id to the consumer its calls count as when they
	// send no X-Tether-Consumer header (server-side stamping). The header wins when present.
	ConsumerByPrincipal map[string]string `json:"consumer_by_principal"`
	// AllowedPeers are the CIDR prefixes (a bare address is one host) whose TCP peers the HTTP
	// server answers; any other peer gets 403 peer_not_allowed before identity, auth or scopes.
	// Empty (default): no restriction.
	AllowedPeers []string `json:"allowed_peers"`
	allowedPeers []netip.Prefix
}

type journalSettings struct {
	MaxEntries int   `json:"max_entries"`
	MaxBytes   int64 `json:"max_bytes"`
}

// relaySettings turns on the optional queued publisher of lifecycle facts to Shared Events. An
// outage never blocks local control: it reads the durable journal by cursor on its own.
type relaySettings struct {
	URL             string `json:"url"`
	TokenFile       string `json:"token_file"`
	App             string `json:"app"`
	IntervalSeconds int    `json:"interval_seconds"`
}

// defaultSeatWorkspaceExclude keeps per-seat runtime homes, local credentials and render state out of
// a private copy of a seat's boot dir.
var defaultSeatWorkspaceExclude = []string{".homes", ".nanite", "*.token", ".git"}

func readSettings(app *module.App) (settings, error) {
	var cfg settings
	raw, err := json.Marshal(app.Config["tether"])
	if err != nil {
		return cfg, fmt.Errorf("tether config: %w", err)
	}
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return cfg, fmt.Errorf("tether config: %w", err)
	}
	if cfg.BootRoot == "" || cfg.Root == "" || cfg.Owner == "" {
		return cfg, errors.New("tether: boot_root, root and owner are required")
	}
	if cfg.ProxyURL != "" {
		for _, v := range []struct{ key, value string }{{"proxy_url", cfg.ProxyURL}, {"public_url", cfg.PublicURL}} {
			u, err := url.Parse(v.value)
			if err != nil || u.Host == "" || u.User != nil || (u.Scheme != "http" && u.Scheme != "https") {
				return cfg, fmt.Errorf("tether: %s must be an absolute HTTP(S) URL without credentials", v.key)
			}
		}
	}
	if cfg.Approvals == "" {
		cfg.Approvals = host.ApprovalsAllow
	}
	if cfg.Approvals != host.ApprovalsAllow && cfg.Approvals != host.ApprovalsAsk {
		return cfg, fmt.Errorf("tether: approvals must be %q or %q, got %q", host.ApprovalsAllow, host.ApprovalsAsk, cfg.Approvals)
	}
	if cfg.MaxConcurrent < 0 {
		return cfg, errors.New("tether: max_concurrent cannot be negative")
	}
	if cfg.MaxConcurrent > 0 {
		slog.Warn("tether: max_concurrent no longer refuses launches (idle sessions never do); use admission.max_live_processes for an infrastructure limit")
	}
	if cfg.Admission.MaxLiveProcesses < 0 || cfg.Admission.MinFreeMemoryMB < 0 {
		return cfg, errors.New("tether: admission limits cannot be negative")
	}
	switch cfg.SeatWorkspaces {
	case "", host.SeatWorkspacesShared, host.SeatWorkspacesPrivate:
	default:
		return cfg, fmt.Errorf("tether: seat_workspaces must be %q or %q", host.SeatWorkspacesShared, host.SeatWorkspacesPrivate)
	}
	if cfg.SeatWorkspaceExclude == nil {
		cfg.SeatWorkspaceExclude = defaultSeatWorkspaceExclude
	}
	if r := cfg.EventsRelay; r != nil {
		u, err := url.Parse(r.URL)
		if err != nil || u.Host == "" || u.User != nil || (u.Scheme != "http" && u.Scheme != "https") || r.TokenFile == "" {
			return cfg, errors.New("tether: events_relay needs an absolute HTTP(S) url without credentials and a token_file")
		}
	}
	for _, r := range cfg.WorkspaceFactRoots {
		if !filepath.IsAbs(r) {
			return cfg, fmt.Errorf("tether: workspace_fact_roots entries must be absolute paths, got %q", r)
		}
	}
	for p, c := range cfg.ConsumerByPrincipal {
		if p == "" || !host.ValidConsumer(c) {
			return cfg, fmt.Errorf("tether: consumer_by_principal: %q -> %q: a principal id and a consumer of [A-Za-z0-9][A-Za-z0-9._:-]{0,63}", p, c)
		}
	}
	if cfg.LifecycleConsumer != "" && !host.ValidConsumer(cfg.LifecycleConsumer) {
		return cfg, fmt.Errorf("tether: invalid lifecycle_consumer %q", cfg.LifecycleConsumer)
	}
	if !host.ValidConsumerGuard(cfg.ConsumerGuard) {
		return cfg, fmt.Errorf("tether: consumer_guard is off, log, filter or enforce, not %q", cfg.ConsumerGuard)
	}
	for _, g := range cfg.LaunchGrants {
		if err := g.Validate(); err != nil {
			return cfg, fmt.Errorf("tether: launch_grants: %w", err)
		}
	}
	if err := requireEnforceForIsolation(app, cfg); err != nil {
		return cfg, err
	}
	if cfg.allowedPeers, err = parseAllowedPeers(cfg.AllowedPeers); err != nil {
		return cfg, err
	}
	for name, command := range cfg.Adapters {
		if strings.TrimSpace(name) == "" || len(command) == 0 || strings.TrimSpace(command[0]) == "" {
			return cfg, fmt.Errorf("tether adapters: %q needs a command", name)
		}
	}
	return cfg, nil
}

func serve(ctx context.Context, app *module.App) error {
	cfg, err := readSettings(app)
	if err != nil {
		return err
	}
	hcfg := host.Config{
		CodexPath:      cfg.CodexPath,
		SurfaceKeyFile: cfg.ProxyKey,
		BootRoot:       cfg.BootRoot, Root: cfg.Root, Owner: cfg.Owner, Adapters: cfg.Adapters,
		SurfaceMCP: cfg.ProxyURL, SurfaceName: cfg.ProxyName, SelfURL: cfg.PublicURL,
		MaxConcurrent: cfg.MaxConcurrent, ShimDir: cfg.ShimDir,
		Approvals: cfg.Approvals, AskSeats: cfg.AskSeats, Floor: cfg.Floor,
		Admission: cfg.Admission, SeatWorkspaces: cfg.SeatWorkspaces, SeatWorkspaceExclude: cfg.SeatWorkspaceExclude,
		AgyLoginDir: cfg.AgyLoginDir, RuntimeSeeds: cfg.RuntimeSeeds, WorkspaceRoot: cfg.WorkspaceRoot, StagingRoot: cfg.StagingRoot,
		SessionMCP: cfg.SessionMCP, WorkspaceFactRoots: cfg.WorkspaceFactRoots, LaunchGrants: cfg.LaunchGrants,
		ConsumerGuard: cfg.ConsumerGuard, ConsumerByPrincipal: cfg.ConsumerByPrincipal,
		// Auth off or permissive: launcher ownership is not enforced (policy, not auth); with enforce it is.
		OpenOwnership: auth.Guard(app) == nil || string(auth.Guard(app).Mode()) != "enforce",
	}
	if _, present := app.Config["lifecycle_bindings"]; !present {
		hcfg.SessionMCPSelector, err = consumerHookSelector(app, "session-mcp")
		if err != nil {
			return err
		}
	}
	if cfg.Outlive {
		self, err := os.Executable()
		if err != nil {
			return err
		}
		hcfg.Shim = []string{self, "shim"}
		if runtime.GOOS == "linux" && os.Getenv("XDG_RUNTIME_DIR") != "" {
			if systemd, err := exec.LookPath("systemd-run"); err == nil {
				hcfg.ShimLauncher = []string{systemd, "--user", "--scope", "--quiet", "--collect"}
			}
		}
	}
	bus, err := startLifecycle(app)
	if err != nil {
		return err
	}
	defer bus.Close(10 * time.Second)
	// The lifecycle journal is durable: sequence numbers and the epoch survive a restart, so a
	// consumer's cursor stays valid and a gap is reported, never silently skipped.
	journal, err := lifecycle.OpenDurable(filepath.Join(cfg.Root, "data", "events"), lifecycle.DurableOptions{MaxEntries: cfg.Journal.MaxEntries, MaxBytes: cfg.Journal.MaxBytes})
	if err != nil {
		return fmt.Errorf("lifecycle journal: %w", err)
	}
	defer func() { _ = journal.Close() }()
	bus.Subscribe("journal", journal)
	if r := cfg.EventsRelay; r != nil {
		host, _ := os.Hostname()
		relayCtx, stopRelay := context.WithCancel(ctx)
		defer stopRelay()
		interval := time.Duration(r.IntervalSeconds) * time.Second
		go func() {
			err := eventsrelay.Run(relayCtx, journal, eventsrelay.Config{URL: r.URL, TokenFile: r.TokenFile, App: r.App, Host: host,
				StateFile: filepath.Join(cfg.Root, "data", "events-relay.json"), Interval: interval}, slog.Default())
			if err != nil && relayCtx.Err() == nil {
				slog.Error("events relay stopped", "err", err)
			}
		}()
	}
	hcfg.Lifecycle = bus
	// With lifecycle_bindings configured, principals must be durable before any reattach: New refuses
	// to start otherwise (docs/lifecycle-bindings.md, Adoption).
	_, hcfg.RequireDurablePrincipals, _ = loadBindings(app)
	db, err := database.Named(app, "chat").Get()
	if err != nil {
		return err
	}
	st, err := sqlitestore.New(ctx, db)
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()
	h, err := host.New(hcfg)
	if err != nil {
		return err
	}
	defer h.Shutdown()
	svc, err := chat.NewService(chat.Config{Agents: h.Agents, Log: st, Control: h.Control(st), Logger: slog.Default()})
	if err != nil {
		return err
	}
	defer func() {
		h.BeginShutdown()
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = svc.Close(shutdown)
	}()
	ch, err := chat.NewHandler(svc, func(context.Context, string, chat.Permission) error { return nil })
	if err != nil {
		return err
	}
	h.SetService(svc)
	if err := startMailbox(ctx, app, bus, h); err != nil {
		return err
	}
	if err := startOpsLease(ctx, app, h); err != nil {
		return err
	}
	registerTools(app, h)

	routes := h.SessionHandler(stopChatStreams(ch))
	scopes := auth.ScopeTable(app)
	var mounts []httphost.Mount
	var installed http.Handler
	if cfg.Catalog != "" {
		if auth.Guard(app) == nil || string(auth.Guard(app).Mode()) != "enforce" {
			return errors.New("installation catalog requires enforced authentication")
		}
		var err error
		if installed, err = installer(cfg, h); err != nil {
			return err
		}
		scopes.Route("*", "/installations", "tether.install")
		mounts = append(mounts, httphost.Mount{Pattern: "/installations", Handler: installed, Raw: true})
	}
	// The launch API is its own surface under its own scope: a launcher key needs tether.launch and
	// does not reach the owner routes (keys that should reach both hold tether.*).
	launcher, err := h.NewLauncher(journal)
	if err != nil {
		return err
	}
	scopes.Route("*", "/launch/v1/*", "tether.launch")
	mounts = append(mounts, httphost.Mount{Pattern: "/launch/v1/", Handler: http.StripPrefix("/launch/v1", h.ConsumerGuard("launch", launcher.Handler())), Raw: true})
	// Read-only presence and events of every launch, for the router and monitors: its own scope, no
	// route that changes anything.
	scopes.Route("*", "/presence/v1/*", "tether.presence")
	mounts = append(mounts, httphost.Mount{Pattern: "/presence/v1/", Handler: http.StripPrefix("/presence/v1", h.ConsumerGuard("presence", launcher.PresenceHandler())), Raw: true})
	// Installations and install profiles, read only, under the same presence scope (S22).
	instRead, profRead := catalogReadHandlers(cfg, installed)
	mounts = append(mounts,
		httphost.Mount{Pattern: "/presence/v1/installations", Handler: instRead, Raw: true},
		httphost.Mount{Pattern: "/presence/v1/profiles", Handler: profRead, Raw: true},
	)
	ownerRoutes := h.ConsumerGuard("owner", routes)
	for _, path := range []string{"/seats", "/seats/", "/sessions/", "/usage", "/approvals", "/approvals/", "/chat/v1/"} {
		pattern := strings.TrimSuffix(path, "/")
		if pattern != path {
			pattern += "/*"
		}
		scopes.Route("*", pattern, "tether.session")
		mounts = append(mounts, httphost.Mount{Pattern: path, Handler: ownerRoutes, Raw: true})
	}
	mounts = append(mounts,
		httphost.Mount{Pattern: "GET /health", Handler: routes, Open: true},
		httphost.Mount{Pattern: "POST /session-mcp/{id}", Handler: routes, Open: true, Raw: true},
	)
	if len(hcfg.Shim) > 0 {
		root := hcfg.ShimDir
		if root == "" {
			root = filepath.Join(hcfg.Root, "shims")
		}
		terminal, err := terminalhost.New(terminalhost.Config{
			BootRoot: cfg.BootRoot, Root: filepath.Join(root, "term"), Adapters: cfg.Adapters,
			Shim:    append(append([]string{}, hcfg.ShimLauncher...), hcfg.Shim...),
			MaxLive: cfg.Admission.MaxLiveProcesses, MaintenanceHeld: h.MaintenanceHeld,
		})
		if err != nil {
			return err
		}
		launcher.SetTerminal(terminalEngine{t: terminal})
		scopes.Route("*", "/terminal/*", "tether.session")
		mounts = append(mounts, httphost.Mount{Pattern: "/terminal/", Handler: terminal.Handler(), Raw: true})
	}
	handler, err := httphost.Handler(app, httphost.Options{Mounts: mounts, NotFound: httphost.NotFoundFlat})
	if err != nil {
		return err
	}
	// allowed_peers wraps the whole server handler, outermost: every route (Tether's mounts, the
	// session routes, /healthz, /api/ identity and setup, the not-found fallback) refuses a peer
	// outside the list before identity, auth or scopes run.
	return httphost.Serve(ctx, app, allowPeers(cfg.allowedPeers, slog.Default(), identity.From(app).Middleware(reattachProxyRoute(handler))), httphost.ServeOptions{})
}

// stopChatStreams releases long polls and event streams while the Substrate
// listener drains, so closing the chat service can detach the live shims.
func stopChatStreams(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		stopping := httphost.Stopping(r)
		if stopping == nil || !strings.HasSuffix(r.URL.Path, "/events") {
			next.ServeHTTP(w, r)
			return
		}
		ctx, cancel := context.WithCancel(r.Context())
		defer cancel()
		go func() {
			select {
			case <-stopping:
				cancel()
			case <-ctx.Done():
			}
		}()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// Old Seat Host shims can still have their original proxy URL in the ACP
// session. Rewrite that path to the same session-token-authenticated endpoint.
func reattachProxyRoute(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if id, ok := strings.CutPrefix(r.URL.Path, "/mcp/s/"); ok && id != "" && !strings.Contains(id, "/") {
			r = r.Clone(r.Context())
			r.URL.Path = "/session-mcp/" + id
			r.URL.RawPath = ""
		}
		next.ServeHTTP(w, r)
	})
}

// errIsolationNeedsEnforce refuses launch grants or lifecycle bindings on a host whose guard does not
// enforce: in off or permissive mode a principal is not verified (off mode stamps a synthetic operator),
// so neither a grant nor a binding can name who it applies to.
var errIsolationNeedsEnforce = errors.New("launch_grants/lifecycle_bindings require auth enforce mode")

// requireEnforceForIsolation refuses to start when tether.launch_grants is non-empty or a lifecycle_bindings
// block is present and the auth guard is not in enforce mode (or there is none). Without either setting a
// host starts in any mode.
func requireEnforceForIsolation(app *module.App, cfg settings) error {
	_, bindings := app.Config["lifecycle_bindings"]
	if len(cfg.LaunchGrants) == 0 && !bindings {
		return nil
	}
	if g := auth.Guard(app); g != nil && string(g.Mode()) == "enforce" {
		return nil
	}
	return errIsolationNeedsEnforce
}
