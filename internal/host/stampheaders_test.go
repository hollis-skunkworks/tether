package host

import (
	"testing"

	"github.com/hollis-skunkworks/tether/internal/seats"
)

func TestExpandStampHeaders(t *testing.T) {
	srv := []seats.MCPServer{{Name: "ops", Type: "http", URL: "http://x/mcp", Headers: []seats.EnvVar{
		{Name: "X-Task-Id", Value: "${TETHER_TASK_ID}"},
		{Name: "X-Agent-Role", Value: "${TETHER_ROLE:-}"},
		{Name: "X-Workstream-Id", Value: "${TETHER_WORKSTREAM_ID:-none}"},
		{Name: "X-Session-Id", Value: "s-${TETHER_SESSION_ID}"},
		{Name: "Authorization", Value: "Bearer ${SECRET}"},
		{Name: "X-Static", Value: "literal"},
		{Name: "X-Other", Value: "${TETHER_LAUNCHED_BY:-}"}, // not a launch stamp: left for the strict path
	}}, {Name: "stdio", Command: "c", Env: []seats.EnvVar{{Name: "E", Value: "${TETHER_TASK_ID}"}}}}
	expandStampHeaders(srv, []string{"TETHER_TASK_ID=CW-9", "TETHER_SESSION_ID=abc", "SECRET=nope", "TETHER_WORKSTREAM_ID="})
	want := map[string]string{"X-Task-Id": "CW-9", "X-Agent-Role": "", "X-Workstream-Id": "none", "X-Session-Id": "s-abc", "Authorization": "Bearer ${SECRET}", "X-Static": "literal", "X-Other": "${TETHER_LAUNCHED_BY:-}"}
	for _, h := range srv[0].Headers {
		if h.Value != want[h.Name] {
			t.Errorf("%s = %q, want %q", h.Name, h.Value, want[h.Name])
		}
	}
	if srv[1].Env[0].Value != "${TETHER_TASK_ID}" {
		t.Errorf("stdio env was expanded: %q", srv[1].Env[0].Value)
	}
}
