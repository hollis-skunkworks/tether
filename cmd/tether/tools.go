package main

import (
	"context"
	"errors"
	"fmt"
	"strings"

	chat "github.com/hollis-labs/libs/agent/chat"
	mcpsrv "github.com/hollis-labs/libs/mcp/plugin-mcp/go-mcp/server"
	"github.com/hollis-labs/substrate/module"
	"github.com/hollis-labs/substrate/modules/auth"
	"github.com/hollis-labs/substrate/modules/mcp"

	"github.com/hollis-skunkworks/tether/internal/host"
)

func registerTools(app *module.App, h *host.Host) {
	register := func(name, description, key string, behavior mcpsrv.Behavior, handler func(context.Context, string) (host.Status, error)) {
		auth.ScopeTable(app).Tool(name, "tether.session")
		mcp.Server(app).RegisterChecked(mcpsrv.Tool{
			Name: name, Description: description,
			InputSchema: mcpsrv.ObjectSchema(map[string]any{key: map[string]any{"type": "string", "minLength": 1}}, key),
			Handler: func(ctx context.Context, args map[string]any) (any, error) {
				if err := mcp.Authorize(ctx, app, name); err != nil {
					return nil, err
				}
				id, _ := args[key].(string)
				if id == "" {
					return nil, errors.New(key + " is required")
				}
				if key == "session_id" && !h.AllowSession(ctx, id, name != "tether_session_status") {
					return nil, fmt.Errorf("%w: session %s", chat.ErrNotFound, id)
				}
				return handler(ctx, id)
			},
		}, behavior)
	}
	register("tether_session_launch", "Open a session from a rendered seat launch description.", "seat", mcpsrv.Writes(), h.OpenSessionByCaller)
	register("tether_session_status", "Read the current state of a session.", "session_id", mcpsrv.Reads("reads session state"), func(_ context.Context, id string) (host.Status, error) { return h.Status(id) })
	register("tether_session_start", "Start or resume an existing session.", "session_id", mcpsrv.Writes(), func(_ context.Context, id string) (host.Status, error) { return h.Start(id) })
	register("tether_session_stop", "Stop a running session.", "session_id", mcpsrv.Writes(), func(_ context.Context, id string) (host.Status, error) { return h.Stop(id) })
	register("tether_session_restart", "Restart a session.", "session_id", mcpsrv.Writes(), func(_ context.Context, id string) (host.Status, error) { return h.Restart(id) })
	// tool registers a session tool with its own arguments (session_id is always required).
	tool := func(name, description string, props map[string]any, behavior mcpsrv.Behavior, handler func(context.Context, string, map[string]any) (any, error)) {
		auth.ScopeTable(app).Tool(name, "tether.session")
		props["session_id"] = map[string]any{"type": "string", "minLength": 1}
		mcp.Server(app).RegisterChecked(mcpsrv.Tool{
			Name: name, Description: description,
			InputSchema: mcpsrv.ObjectSchema(props, "session_id"),
			Handler: func(ctx context.Context, args map[string]any) (any, error) {
				if err := mcp.Authorize(ctx, app, name); err != nil {
					return nil, err
				}
				id, _ := args["session_id"].(string)
				if id == "" {
					return nil, errors.New("session_id is required")
				}
				if !h.AllowSession(ctx, id, true) {
					return nil, fmt.Errorf("%w: session %s", chat.ErrNotFound, id)
				}
				return handler(ctx, id, args)
			},
		}, behavior)
	}
	str := func(args map[string]any, k string) string { v, _ := args[k].(string); return v }
	tool("tether_session_send_turn",
		"Send input to an existing session. mode now (default) runs it now and is refused while the agent is busy; "+
			"queue holds it for the next turn and wakes an idle agent; steer puts it into the running turn "+
			"(refused when nothing is running or the agent did not advertise steering). Retries with the same "+
			"client_request_id land once.",
		map[string]any{
			"text":              map[string]any{"type": "string", "minLength": 1},
			"mode":              map[string]any{"type": "string", "enum": []string{"now", "queue", "steer"}},
			"client_request_id": map[string]any{"type": "string"},
		}, mcpsrv.Writes(), func(ctx context.Context, id string, args map[string]any) (any, error) {
			text := str(args, "text")
			if strings.TrimSpace(text) == "" {
				return nil, errors.New("text is required")
			}
			return h.SendMode(ctx, id, text, str(args, "client_request_id"), str(args, "mode"))
		})
	tool("tether_session_wake",
		"Make an existing session ready: starts it if stopped (delivering input queued meanwhile), or reports already_running. Never creates a session.",
		map[string]any{}, mcpsrv.Writes(), func(_ context.Context, id string, _ map[string]any) (any, error) {
			result, st, err := h.Wake(id)
			if err != nil {
				return nil, err
			}
			return map[string]any{"result": result, "session": st}, nil
		})
	tool("tether_session_interrupt",
		"Cancel only the running turn (run_id: only that run). Pending input stays queued and the queue is paused; tether_session_start resumes it.",
		map[string]any{"run_id": map[string]any{"type": "string"}}, mcpsrv.Writes(), func(_ context.Context, id string, args map[string]any) (any, error) {
			st, pending, err := h.Interrupt(id, str(args, "run_id"), nil)
			if err != nil {
				return nil, err
			}
			ids := []string{}
			for _, q := range pending {
				ids = append(ids, q.ID)
			}
			return map[string]any{"result": "cancel_requested", "run_id": st.ActiveRun, "pending_input": ids, "queue_paused": true}, nil
		})
}
