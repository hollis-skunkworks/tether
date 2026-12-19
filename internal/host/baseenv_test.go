package host

import (
	"slices"
	"strings"
	"testing"
)

// The base environment a launched session starts from never carries the host's own configuration,
// the outer session's identity, or the host user's SSH agent (CW-20261219-0019).
func TestBaseEnvDropsHostOnlyVariables(t *testing.T) {
	in := []string{
		"HOME=/home/u", "PATH=/usr/bin", "LANG=C.UTF-8",
		"SUBSTRATE_CONFIG=/host/config.json",
		"TETHER_SESSION_ID=outer.1", "OPS_TOKEN_FILE=/x/ops.token", "OPS_TOKEN_STATUS_FILE=/x/status.json",
		"SSH_AUTH_SOCK=/run/user/1000/gcr/ssh", "SSH_AGENT_PID=4242",
		"SSH_AUTH_SOCKET_NOT_A_MATCH=keep", // only the exact names are dropped
	}
	out := baseEnv(in)
	for _, kv := range out {
		for _, gone := range []string{"SUBSTRATE_CONFIG=", "TETHER_", "OPS_TOKEN_FILE=", "OPS_TOKEN_STATUS_FILE=", "SSH_AUTH_SOCK=", "SSH_AGENT_PID="} {
			if strings.HasPrefix(kv, gone) {
				t.Fatalf("base env kept %q", kv)
			}
		}
	}
	for _, keep := range []string{"HOME=/home/u", "PATH=/usr/bin", "LANG=C.UTF-8", "SSH_AUTH_SOCKET_NOT_A_MATCH=keep"} {
		if !slices.Contains(out, keep) {
			t.Fatalf("base env dropped %q: %v", keep, out)
		}
	}
}
