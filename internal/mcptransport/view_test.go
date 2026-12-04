package mcptransport

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/hollis-labs/tether/internal/config"
	"github.com/hollis-labs/tether/internal/identity"
	"github.com/hollis-labs/tether/internal/mcpgateway"
	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestViewOptions_BootToolsCannotBeBroadened(t *testing.T) {
	for _, mode := range []string{"flat", "search"} {
		floor, err := mcpgateway.ParseToolAllowlist(`["one_read"]`)
		if err != nil {
			t.Fatal(err)
		}
		snapshot := mcpgateway.SessionPolicy{SessionID: "s", Servers: []string{"one"}, ToolProfile: floor}.Seal()
		// Round trip the immutable snapshot as the store does.
		raw, _ := json.Marshal(snapshot)
		var stored mcpgateway.SessionPolicy
		if err := json.Unmarshal(raw, &stored); err != nil {
			t.Fatal(err)
		}
		opts, err := ViewOptions(Caller{Policy: stored}, mcpgateway.Config{Profiles: map[string]mcpgateway.Profile{"full": {}}}, []mcpgateway.Selector{{Value: "full", Source: "request"}}, []mcpgateway.Selector{{Value: mode, Source: "request"}})
		if err != nil {
			t.Fatal(err)
		}
		policy := mcpgateway.Policy{Selection: opts.Profile, Floors: opts.AuthorityProfiles}
		if policy.Exclusion(mcpgateway.Entry{Tool: &mcpsdk.Tool{Name: "one_read"}}) != "" {
			t.Fatal("allowed tool denied")
		}
		if policy.Exclusion(mcpgateway.Entry{Tool: &mcpsdk.Tool{Name: "one_write"}}) == "" {
			t.Fatal("request widened boot grant")
		}
	}
}

func TestViewOptions_LaunchProfileIsImmutableAuthorityFloor(t *testing.T) {
	id := "readonly"
	floor := mcpgateway.Profile{ReadOnly: true, Servers: []string{"one"}, Tools: mcpgateway.ToolRules{Deny: []string{"*_private"}}}
	caller := Caller{Policy: mcpgateway.SessionPolicy{SessionID: "s", Servers: []string{"one", "two"}, Profile: &id, LaunchProfile: &floor}.Seal()}
	// A later profile edit and an explicit broader selection must not remove
	// the credential's launch-time rules captured in the sealed snapshot.
	cfg := mcpgateway.Config{Profiles: map[string]mcpgateway.Profile{"readonly": {}, "full": {Servers: []string{"one", "two"}}}}
	opts, err := ViewOptions(caller, cfg, []mcpgateway.Selector{{Value: "full", Source: "request"}}, []mcpgateway.Selector{{Value: "search", Source: "request"}})
	if err != nil {
		t.Fatal(err)
	}
	policy := mcpgateway.Policy{Selection: opts.Profile, Floors: opts.AuthorityProfiles}
	for _, entry := range []mcpgateway.Entry{{Origin: "one", Tool: &mcpsdk.Tool{Name: "one_write"}}, {Origin: "one", Tool: &mcpsdk.Tool{Name: "one_private", Annotations: &mcpsdk.ToolAnnotations{ReadOnlyHint: true}}}, {Origin: "two", Tool: &mcpsdk.Tool{Name: "two_read", Annotations: &mcpsdk.ToolAnnotations{ReadOnlyHint: true}}}} {
		if policy.Exclusion(entry) == "" {
			t.Fatal("request loosened launch floor", entry.Tool.Name)
		}
	}
	read := mcpgateway.Entry{Origin: "one", Tool: &mcpsdk.Tool{Name: "one_read", Annotations: &mcpsdk.ToolAnnotations{ReadOnlyHint: true}}}
	if reason := policy.Exclusion(read); reason != "" {
		t.Fatal("launch floor over-restricted permitted read", reason)
	}
	if _, err := ViewOptions(caller, cfg, []mcpgateway.Selector{{Value: "missing", Source: "request"}}, nil); err == nil {
		t.Fatal("unknown requested profile accepted")
	}
}

func TestPrincipalProfileLimitsExternalSeat(t *testing.T) {
	const id = "msg://service/example/test"
	cat := &config.Catalog{MCPServerEnabled: map[string]bool{"ledger": true}}
	cat.Global.Identity.MCPGrants = map[string]config.PrincipalMCPGrant{id: {Profile: "records"}}
	cat.Global.MCP.Profiles = map[string]mcpgateway.Profile{
		"records": {Servers: []string{"ledger"}, Tools: mcpgateway.ToolRules{Allow: []string{"record_get"}}},
		"other":   {},
	}
	resolver := CallerResolver{Catalog: func(context.Context) (*config.Catalog, error) { return cat, nil }}
	ctx := identity.WithPrincipal(t.Context(), identity.Principal{Verified: true, Kind: "service", ID: id})
	caller, err := resolver.Resolve(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"flat", "search"} {
		opts, err := ViewOptions(caller, cat.Global.MCP, []mcpgateway.Selector{{Value: "other", Source: "request"}}, []mcpgateway.Selector{{Value: mode, Source: "request"}})
		if err != nil {
			t.Fatal(err)
		}
		policy := mcpgateway.Policy{Selection: opts.Profile, Floors: opts.AuthorityProfiles}
		for _, tc := range []struct {
			origin, name string
			allowed      bool
		}{{"ledger", "record_get", true}, {"ledger", "dispatch", false}, {"other", "record_get", false}} {
			allowed := policy.Exclusion(mcpgateway.Entry{Origin: tc.origin, Tool: &mcpsdk.Tool{Name: tc.name}}) == ""
			if allowed != tc.allowed {
				t.Errorf("%s: %s/%s allowed=%v", mode, tc.origin, tc.name, allowed)
			}
		}
	}
	for _, grant := range []config.PrincipalMCPGrant{{Profile: "missing"}, {Profile: "other"}, {Profile: "records", Servers: []string{"ledger"}}} {
		cat.Global.Identity.MCPGrants[id] = grant
		if _, err := resolver.Resolve(ctx); err == nil {
			t.Errorf("invalid principal grant accepted: %+v", grant)
		}
	}
}
