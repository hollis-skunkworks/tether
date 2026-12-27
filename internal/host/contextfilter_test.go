package host

import (
	"net/url"
	"testing"
)

// With auth off every consumer shares one launch namespace, so a consumer scopes its listing by the
// context it stamped: ?consumer=<name> or ?context.<key>=<value> on sessions and events.
func TestContextFilterScopesListingsToOneConsumer(t *testing.T) {
	e := newOpenedByEnv(t)
	open := func(id, consumer string) string {
		t.Helper()
		c, v := e.asLauncher(pLaunchO, "POST", "/seats/skills/sessions", `{"launch_id":"`+id+`","wait_seconds":0,"context":{"consumer":"`+consumer+`"}}`)
		if c != 200 && c != 202 {
			t.Fatalf("launch %s: %d %v", id, c, v)
		}
		return v["id"].(string)
	}
	ops, tach := open("ops-filter-1", "ops"), open("tachyon-filter-1", "tachyon")

	ids := func(path string) map[string]bool {
		t.Helper()
		c, v := e.asLauncher(pLaunchO, "GET", path, "")
		if c != 200 {
			t.Fatalf("GET %s: %d %v", path, c, v)
		}
		out := map[string]bool{}
		for _, s := range v["sessions"].([]any) {
			out[s.(map[string]any)["id"].(string)] = true
		}
		return out
	}
	if got := ids("/sessions?consumer=tachyon"); !got[tach] || got[ops] || len(got) != 1 {
		t.Errorf("?consumer=tachyon: %v", got)
	}
	if got := ids("/sessions?context.consumer=ops"); !got[ops] || got[tach] || len(got) != 1 {
		t.Errorf("?context.consumer=ops: %v", got)
	}
	if got := ids("/sessions"); !got[ops] || !got[tach] {
		t.Errorf("unfiltered list lost a session: %v", got)
	}

	// Events: only the filtered consumer's sessions.
	c, v := e.asLauncher(pLaunchO, "GET", "/events?consumer=tachyon", "")
	if c != 200 {
		t.Fatalf("events: %d %v", c, v)
	}
	evs, _ := v["events"].([]any)
	if len(evs) == 0 {
		t.Fatal("no tachyon events")
	}
	for _, ev := range evs {
		if s := ev.(map[string]any)["session"]; s != tach {
			t.Errorf("filtered events include session %v", s)
		}
	}

	// The shared parser ignores malformed keys and maps the shorthand.
	f := contextFilter(url.Values{"consumer": {"x"}, "context.Bad-Key": {"y"}, "context.team": {"z"}})
	if len(f) != 2 || f["consumer"] != "x" || f["team"] != "z" {
		t.Errorf("contextFilter: %v", f)
	}
}
