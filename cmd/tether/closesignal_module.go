package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/hollis-labs/substrate/module"

	"github.com/hollis-skunkworks/tether/internal/closesignal"
	"github.com/hollis-skunkworks/tether/internal/lifecycle"
)

// The Ops close module (S06, D13): a lifecycle subscriber that reports an ended agent to Ops
// session_close_system, and a compaction checkpoint to session_checkpoint. Settings come from
// the "ops_close" config block; an absent block (or one with neither url nor token_file) is off,
// and a block with only one of them is a start error so a half-configured hook cannot look live.
//
//	"ops_close": {"url": "https://ops.example/mcp", "token_file": "/run/secrets/ops-close",
//	              "actor": "msg://service/tether/<host>", "spool_dir": "/var/lib/tether/ops-close"}
func init() { registerLifecycleModule("ops-close", startOpsClose) }

type opsCloseSettings struct {
	URL       string `json:"url"`
	TokenFile string `json:"token_file"`
	Actor     string `json:"actor"`
	SpoolDir  string `json:"spool_dir"`
}

func startOpsClose(app *module.App, bus *lifecycle.Bus) error {
	raw, present := app.Config["ops_close"]
	if !present {
		return nil
	}
	enc, err := json.Marshal(raw)
	if err != nil {
		return fmt.Errorf("ops_close config: %w", err)
	}
	var cfg opsCloseSettings
	dec := json.NewDecoder(strings.NewReader(string(enc)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return fmt.Errorf("ops_close config: %w", err)
	}
	if cfg.URL == "" && cfg.TokenFile == "" {
		return nil
	}
	if cfg.URL == "" || cfg.TokenFile == "" {
		return errors.New("ops_close: url and token_file are both required")
	}
	sel, err := hookSelector(app, "ops-close", true)
	if err != nil {
		return err
	}
	// The bus retries with backoff; the spool makes a signal survive a host restart.
	c := closesignal.New(closesignal.Config{URL: cfg.URL, TokenFile: cfg.TokenFile, Actor: cfg.Actor, SpoolDir: cfg.SpoolDir, Attempts: 1})
	go c.Run(context.Background(), 30*time.Second)
	bus.SubscribeFor("ops-close", &opsCloseSubscriber{c: c, exited: map[string]bool{}}, sel, lifecycle.Exited, lifecycle.Closed, lifecycle.Detached, lifecycle.Checkpoint)
	return nil
}

type opsCloseSubscriber struct {
	c      *closesignal.Consumer
	mu     sync.Mutex
	exited map[string]bool // Session+Incarnation of every exit already handled
	order  []string
}

func incarnationKey(e lifecycle.Event) string {
	return fmt.Sprintf("%s|%d", e.Session, e.Incarnation.UnixNano())
}

func (s *opsCloseSubscriber) Handle(ctx context.Context, e lifecycle.Event) error {
	if e.Kind == lifecycle.Closed {
		// Archiving a stopped session emits Closed without a fresh Exited; archiving a running
		// one is preceded by its Exited. Report a close only when no exit covered the incarnation.
		s.mu.Lock()
		covered := s.exited[incarnationKey(e)]
		s.mu.Unlock()
		if covered {
			return nil
		}
	}
	ev, ok := closeEventFor(e)
	if !ok {
		return nil
	}
	if err := s.c.Handle(ctx, ev); err != nil {
		return err
	}
	if e.Kind == lifecycle.Exited {
		s.mu.Lock()
		k := incarnationKey(e)
		if !s.exited[k] {
			s.exited[k] = true
			s.order = append(s.order, k)
			if len(s.order) > 4096 {
				delete(s.exited, s.order[0])
				s.order = s.order[1:]
			}
		}
		s.mu.Unlock()
	}
	return nil
}

// closeEventFor maps a lifecycle event to a close signal. Detached and Reattached are never
// subscribed, so a host that leaves agents running closes nothing.
func closeEventFor(e lifecycle.Event) (closesignal.Event, bool) {
	out := closesignal.Event{Session: e.Session, StartedAt: e.Incarnation, LastStatus: e.LastStatus, TranscriptRef: e.TranscriptRef}
	switch e.Kind {
	case lifecycle.Checkpoint:
		// Ops records the pointer; a checkpoint without one carries nothing to record.
		if e.TranscriptRef == "" {
			return out, false
		}
		out.Kind = closesignal.Compaction
	case lifecycle.Detached:
		// The host is going down and leaves the agent running: closesignal drops it.
		out.Kind = closesignal.Detach
	case lifecycle.Closed:
		// Archived with no exit handled for this incarnation (the subscriber dedupes).
		out.Kind = closesignal.Exit
		out.LastStatus = "closed by " + e.Actor
	case lifecycle.Exited:
		switch {
		case e.Reason == lifecycle.ReasonKill || e.Signal != "":
			out.Kind = closesignal.Kill
		case e.Reason == lifecycle.ReasonExpired:
			out.Kind = closesignal.Expired
		case e.Reason == lifecycle.ReasonSupervisor:
			out.Kind = closesignal.Supervisor
		default: // exit, crash, stop
			out.Kind = closesignal.Exit
		}
		if out.LastStatus == "" {
			out.LastStatus = "agent ended: " + e.Reason
		}
	default:
		return out, false
	}
	return out, e.Session != ""
}
