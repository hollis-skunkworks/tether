package main

import (
	"context"
	"errors"
	"strings"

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
				return handler(ctx, id)
			},
		}, behavior)
	}
	register("tether_session_launch", "Open a session from a rendered seat launch description.", "seat", mcpsrv.Writes(), h.OpenSession)
	register("tether_session_status", "Read the current state of a session.", "session_id", mcpsrv.Reads("reads session state"), func(_ context.Context, id string) (host.Status, error) { return h.Status(id) })
	register("tether_session_start", "Start or resume an existing session.", "session_id", mcpsrv.Writes(), func(_ context.Context, id string) (host.Status, error) { return h.Start(id) })
	register("tether_session_stop", "Stop a running session.", "session_id", mcpsrv.Writes(), func(_ context.Context, id string) (host.Status, error) { return h.Stop(id) })
	register("tether_session_restart", "Restart a session.", "session_id", mcpsrv.Writes(), func(_ context.Context, id string) (host.Status, error) { return h.Restart(id) })
	const send = "tether_session_send_turn"
	auth.ScopeTable(app).Tool(send, "tether.session")
	mcp.Server(app).RegisterChecked(mcpsrv.Tool{
		Name:        send,
		Description: "Send input to an existing session, or steer its running turn when the adapter supports it.",
		InputSchema: mcpsrv.ObjectSchema(map[string]any{
			"session_id":        map[string]any{"type": "string", "minLength": 1},
			"text":              map[string]any{"type": "string", "minLength": 1},
			"client_request_id": map[string]any{"type": "string"},
		}, "session_id", "text"),
		Handler: func(ctx context.Context, args map[string]any) (any, error) {
			if err := mcp.Authorize(ctx, app, send); err != nil {
				return nil, err
			}
			id, _ := args["session_id"].(string)
			text, _ := args["text"].(string)
			requestID, _ := args["client_request_id"].(string)
			if id == "" || strings.TrimSpace(text) == "" {
				return nil, errors.New("session_id and text are required")
			}
			st, err := h.Status(id)
			if err != nil {
				return nil, err
			}
			return h.SendToSeatOpts(ctx, st.Seat, host.SendOpts{Session: id, Text: text, RequestID: requestID})
		},
	}, mcpsrv.Writes())
}
