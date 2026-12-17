package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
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
	// The bus retries with backoff; the spool makes a signal survive a host restart.
	c := closesignal.New(closesignal.Config{URL: cfg.URL, TokenFile: cfg.TokenFile, Actor: cfg.Actor, SpoolDir: cfg.SpoolDir, Attempts: 1})
	go c.Run(context.Background(), 30*time.Second)
	bus.Subscribe("ops-close", opsCloseSubscriber{c}, lifecycle.Exited, lifecycle.Closed, lifecycle.Checkpoint)
	return nil
}

type opsCloseSubscriber struct{ c *closesignal.Consumer }

func (s opsCloseSubscriber) Handle(ctx context.Context, e lifecycle.Event) error {
	ev, ok := closeEventFor(e)
	if !ok {
		return nil
	}
	return s.c.Handle(ctx, ev)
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
	case lifecycle.Closed:
		// A session archived by its launcher, the owner or the system: if the agent's exit
		// already closed this incarnation in Ops, this is a no-op there.
		out.Kind = closesignal.Supervisor
		if out.LastStatus == "" {
			out.LastStatus = "session closed by " + e.Actor
		}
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
