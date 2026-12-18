package ledger

import (
	"strings"
	"testing"
)

func mustFP(t *testing.T, v any) string {
	t.Helper()
	fp, err := Fingerprint(v)
	if err != nil {
		t.Fatal(err)
	}
	return fp
}

func TestFingerprintStability(t *testing.T) {
	a := map[string]any{"seat": "dev", "context": map[string]any{"z": 1, "a": []any{"x", map[string]any{"q": true, "b": 2.5}}}, "launch_id": "L"}
	b := map[string]any{"launch_id": "L", "context": map[string]any{"a": []any{"x", map[string]any{"b": 2.5, "q": true}}, "z": 1}, "seat": "dev"}
	fa := mustFP(t, a)
	if !strings.HasPrefix(fa, "sha256:") || len(fa) != len("sha256:")+64 {
		t.Fatalf("format: %q", fa)
	}
	for range 20 { // map iteration order varies per run
		if mustFP(t, a) != fa || mustFP(t, b) != fa {
			t.Fatal("fingerprint not stable across key order")
		}
	}
	type req struct {
		Seat     string         `json:"seat"`
		LaunchID string         `json:"launch_id"`
		Context  map[string]any `json:"context"`
	}
	if got := mustFP(t, req{Seat: "dev", LaunchID: "L", Context: b["context"].(map[string]any)}); got != fa {
		t.Fatal("struct and map of the same JSON differ")
	}
	// Changes at any depth change it; array order matters.
	c := map[string]any{"seat": "dev", "context": map[string]any{"z": 1, "a": []any{"x", map[string]any{"q": false, "b": 2.5}}}, "launch_id": "L"}
	d := map[string]any{"seat": "dev", "context": map[string]any{"z": 1, "a": []any{map[string]any{"q": true, "b": 2.5}, "x"}}, "launch_id": "L"}
	if mustFP(t, c) == fa || mustFP(t, d) == fa {
		t.Fatal("different input gave the same fingerprint")
	}
	// No HTML escaping and canonical number text: known vector.
	if mustFP(t, map[string]any{"t": "<a&b>"}) == mustFP(t, map[string]any{"t": "\\u003ca\\u0026b\\u003e"}) {
		t.Fatal("escaping collision")
	}
}

func TestFingerprintNilEmpty(t *testing.T) {
	var nilMap map[string]any
	var nilSlice []string
	base := mustFP(t, map[string]any{"text": "hi"})
	for name, v := range map[string]any{
		"nil":         map[string]any{"text": "hi", "meta": nil},
		"nil map":     map[string]any{"text": "hi", "meta": nilMap},
		"empty map":   map[string]any{"text": "hi", "meta": map[string]any{}},
		"nil slice":   map[string]any{"text": "hi", "meta": nilSlice},
		"empty slice": map[string]any{"text": "hi", "meta": []any{}},
		"nested":      map[string]any{"text": "hi", "meta": map[string]any{"inner": map[string]any{}}},
	} {
		if got := mustFP(t, v); got != base {
			t.Errorf("%s: %s != %s", name, got, base)
		}
	}
	if mustFP(t, nil) != mustFP(t, map[string]any{}) || mustFP(t, nil) != mustFP(t, []int{}) {
		t.Fatal("top-level nil vs empty differ")
	}
	// Zero scalars are not dropped.
	if mustFP(t, map[string]any{"text": "hi", "n": 0}) == base || mustFP(t, map[string]any{"text": "hi", "s": ""}) == base {
		t.Fatal("zero scalar treated as absent")
	}
	if _, err := Fingerprint(func() {}); err == nil {
		t.Fatal("unencodable value accepted")
	}
}
