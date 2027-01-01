package host

import (
	"regexp"
	"strings"

	"github.com/hollis-skunkworks/tether/internal/seats"
)

// stampRE matches ${TETHER_NAME} and ${TETHER_NAME:-default} in an MCP header value.
var stampRE = regexp.MustCompile(`\$\{(TETHER_[A-Z][A-Z0-9_]{0,40})(?::-([^}]*))?\}`)

// expandStampHeaders gives an ACP agent the same header stamping Claude Code's .mcp.json reader does
// natively. The seat's .mcp.json is passed to the agent as session/new mcpServers, where header
// values are literal, so a template such as X-Task-Id: ${TETHER_TASK_ID:-} would reach the server
// unexpanded. Only TETHER_* names are expanded, from the session's own environment (launch
// identity, never the host's); a name the session does not have expands to its default or to the
// empty string and never fails the start. Anything else in a header is left as written.
func expandStampHeaders(servers []seats.MCPServer, env []string) {
	vals := map[string]string{}
	for _, kv := range env {
		if k, v, ok := strings.Cut(kv, "="); ok && strings.HasPrefix(k, "TETHER_") {
			vals[k] = v
		}
	}
	for i := range servers {
		for j := range servers[i].Headers {
			h := &servers[i].Headers[j]
			if !strings.Contains(h.Value, "${TETHER_") {
				continue
			}
			h.Value = stampRE.ReplaceAllStringFunc(h.Value, func(m string) string {
				sm := stampRE.FindStringSubmatch(m)
				if v := vals[sm[1]]; v != "" {
					return v
				}
				return sm[2]
			})
		}
	}
}
