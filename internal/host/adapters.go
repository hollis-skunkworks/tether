package host

import "strings"

// adapterProfile is what differs between ACP agent adapters: the names of their session config
// options and modes, and environment they need. Everything else in a seat's lifecycle is ACP.
type adapterProfile struct {
	// Provider names the adapter in run records and chat events.
	Provider string
	// ModelOption and EffortOption are the session/set_config_option ids for the seat's model and
	// effort ("" when the adapter takes them some other way).
	ModelOption  string
	EffortOption string
	// AskMode is the ACP session mode in which the agent asks before using tools.
	AskMode string
	// Env is set for the agent unless the seat's launch.json sets the same key.
	Env []string
	// ClaudeMeta: the adapter takes Agent SDK options in session/new _meta.claudeCode.
	ClaudeMeta bool
	// Steering: the adapter is known to serve ACP _session/steering (send now). What a running
	// agent advertised at initialize takes precedence.
	Steering bool
}

var adapterProfiles = map[string]adapterProfile{
	"agy": {Provider: "agy-acp", ModelOption: "model", EffortOption: "thought_level", AskMode: "default"},
	// nanite acp (hollis-labs/nanite >= v0.22.0): options model and effort (low|medium|high), modes
	// default, accept-edits, plan and yolo. Steering is advertised at initialize from v0.23.0
	// (_meta.steering.supported), which takes precedence over this profile once it has started.
	"nanite": {Provider: "nanite-acp", ModelOption: "model", EffortOption: "effort", AskMode: "default"},
	"claude": {Provider: "claude-agent-acp", EffortOption: "effort", AskMode: "default", ClaudeMeta: true, Steering: true},
	// codex-acp (agentclientprotocol/codex-acp): modes read-only, workspace-write, agent,
	// agent-full-access; options model, reasoning_effort. NO_BROWSER keeps it from offering a
	// browser login on a headless host (it uses the account in CODEX_HOME).
	// It serves _session/steering with idleBehavior promptRequired (v2.12.1 advertises it).
	"codex": {Provider: "codex-acp", ModelOption: "model", EffortOption: "reasoning_effort", AskMode: "read-only",
		Env: []string{"NO_BROWSER=1"}, Steering: true},
}

// profileFor is the profile of a seat's adapter; an unknown adapter is driven as plain ACP.
func profileFor(adapter string) adapterProfile {
	if p, ok := adapterProfiles[adapter]; ok {
		return p
	}
	return adapterProfile{Provider: adapter + "-acp"}
}

// withProfileEnv adds the profile's environment where the seat set none.
func withProfileEnv(env []string, p adapterProfile) []string {
	for _, kv := range p.Env {
		if k, v, ok := strings.Cut(kv, "="); ok {
			env = withDefaultEnv(env, k, v)
		}
	}
	return env
}
