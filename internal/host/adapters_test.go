package host

import "testing"

func TestAgyProfile(t *testing.T) {
	p := profileFor("agy")
	if p.Provider != "agy-acp" || p.ModelOption != "model" || p.EffortOption != "thought_level" || p.AskMode != "default" {
		t.Fatalf("agy profile = %+v", p)
	}
	if p := profileFor("unknown"); p.Provider != "unknown-acp" || p.AskMode != "" {
		t.Fatalf("unknown profile = %+v", p)
	}
}
