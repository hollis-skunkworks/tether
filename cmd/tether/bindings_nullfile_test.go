package main

import (
	"bytes"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"gopkg.in/yaml.v3"
)

// captureDebug routes slog's default logger to a buffer at debug level for the test.
func captureDebug(t *testing.T) func() string {
	t.Helper()
	var mu sync.Mutex
	var buf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(lockedWriter{&mu, &buf}, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return func() string { mu.Lock(); defer mu.Unlock(); return buf.String() }
}

type lockedWriter struct {
	mu *sync.Mutex
	b  *bytes.Buffer
}

func (w lockedWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.b.Write(p)
}

func writeConfig(t *testing.T, text string) string {
	t.Helper()
	f := filepath.Join(t.TempDir(), "tether.yaml")
	if err := os.WriteFile(f, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return f
}

// The SUBSTRATE_CONFIG re-parse only ADDS the refusal of an explicit null or empty top-level
// lifecycle_bindings (F2). It never fails a start the config module would allow: no file, an unreadable
// or unparsable one, a non-mapping document or odd types under unrelated keys are skipped with a debug log.
func TestNullBindingsReparseOnlyAddsTheNullRefusal(t *testing.T) {
	valid := bindingBlock(false, map[string][]string{"ops-actor": {opsWho}})

	// Env only (no SUBSTRATE_CONFIG): nothing to re-read, the config stands.
	t.Setenv("SUBSTRATE_CONFIG", "")
	if _, err := startBus(t, map[string]any{"lifecycle_bindings": valid}); err != nil {
		t.Fatalf("env-only start refused: %v", err)
	}
	if _, err := startBus(t, map[string]any{}); err != nil {
		t.Fatalf("no config start refused: %v", err)
	}

	// A JSON file with a valid block starts (app.Config is what the config module merged from it).
	t.Setenv("SUBSTRATE_CONFIG", writeConfig(t, `{"tether": {}, "lifecycle_bindings": {"hooks": {"ops-actor": {"principals": ["`+opsWho+`"]}}}}`))
	if _, err := startBus(t, map[string]any{"lifecycle_bindings": valid}); err != nil {
		t.Fatalf("valid JSON block refused: %v", err)
	}
	// An empty mapping is a block with no hooks (it selects nothing): not null, not refused here.
	t.Setenv("SUBSTRATE_CONFIG", writeConfig(t, "lifecycle_bindings: {}\n"))
	if err := nullBindingsInConfigFile(); err != nil {
		t.Fatalf("empty mapping refused by the re-parse: %v", err)
	}

	// Explicit null or empty: refused.
	for name, text := range map[string]string{
		"json null":    `{"tether": {}, "lifecycle_bindings": null}`,
		"yaml tilde":   "lifecycle_bindings: ~\n",
		"yaml bare":    "tether: {}\nlifecycle_bindings:\n",
		"empty string": "lifecycle_bindings: \"\"\n",
		"yaml alias":   "x: &n null\nlifecycle_bindings: *n\n",
		// Odd types under another key must not hide the null (a map[string]any decode fails on them).
		"null beside odd types": "other: {1: a, [x]: b}\nlifecycle_bindings: null\n",
	} {
		t.Setenv("SUBSTRATE_CONFIG", writeConfig(t, text))
		_, err := startBus(t, map[string]any{})
		if err == nil || !strings.Contains(err.Error(), "lifecycle_bindings is") {
			t.Errorf("%s: started (err %v)", name, err)
		}
	}

	// Unreadable, unparsable or odd-typed files: never a failure from the re-parse; logged at debug.
	logs := captureDebug(t)
	dir := t.TempDir() // reading a directory fails for every user, root included
	cases := map[string]string{
		"missing file":   filepath.Join(t.TempDir(), "absent.yaml"),
		"directory":      dir,
		"unparsable":     writeConfig(t, "{{{ not yaml"),
		"top-level list": writeConfig(t, "- a\n- b\n"),
		"scalar doc":     writeConfig(t, "just a string\n"),
		"odd types": writeConfig(t, "other: {1: a, [x]: b}\nbin: !!binary aGVsbG8=\nwhen: 2026-12-27\n"+
			"lifecycle_bindings:\n  hooks:\n    ops-actor:\n      principals: [\""+opsWho+"\"]\n"),
		"empty file": writeConfig(t, ""),
	}
	if os.Geteuid() != 0 {
		f := writeConfig(t, "lifecycle_bindings: null\n")
		if err := os.Chmod(f, 0); err != nil {
			t.Fatal(err)
		}
		cases["mode 000"] = f
	}
	for name, path := range cases {
		t.Setenv("SUBSTRATE_CONFIG", path)
		if err := nullBindingsInConfigFile(); err != nil {
			t.Errorf("%s: re-parse failed the start: %v", name, err)
		}
		if _, err := startBus(t, map[string]any{}); err != nil {
			t.Errorf("%s: start refused: %v", name, err)
		}
	}
	out := logs()
	for _, want := range []string{"not readable", "not parsable", "not a mapping"} {
		if !strings.Contains(out, "level=DEBUG") || !strings.Contains(out, want) {
			t.Errorf("no debug log %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "level=ERROR") || strings.Contains(out, "level=WARN") {
		t.Errorf("re-parse skip logged above debug:\n%s", out)
	}
}

// Merge keys: Substrate's config module decodes the file into map[string]any, which applies YAML `<<`
// merges, so a null lifecycle_bindings inherited through a merge is dropped like an explicit one. The
// re-parse resolves merges the same way (explicit keys win, earlier merge sources win) and refuses it.
func TestNullBindingsReparseResolvesMergeKeys(t *testing.T) {
	valid := bindingBlock(false, map[string][]string{"ops-actor": {opsWho}})
	cases := []struct {
		name, text string
		refused    bool
	}{
		{"null inherited via <<", "base: &b {lifecycle_bindings: null}\ntether: {}\n<<: *b\n", true},
		{"tilde inherited via << sequence", "a: &a {x: 1}\nb: &b {lifecycle_bindings: ~}\n<<: [*a, *b]\n", true},
		{"null through a nested merge", "inner: &i {lifecycle_bindings: null}\nouter: &o {<<: *i}\n<<: *o\n", true},
		{"explicit O-only binding overrides a merged null", "base: &b {lifecycle_bindings: null}\n<<: *b\nlifecycle_bindings:\n  hooks:\n    ops-actor:\n      principals: [\"" + opsWho + "\"]\n", false},
		{"explicit binding before the merge also wins", "base: &b {lifecycle_bindings: null}\nlifecycle_bindings: {hooks: {ops-actor: {principals: [\"" + opsWho + "\"]}}}\n<<: *b\n", false},
		{"merged valid block", "base: &b {lifecycle_bindings: {hooks: {ops-actor: {principals: [\"" + opsWho + "\"]}}}}\n<<: *b\n", false},
		{"earlier merge source wins over a later null", "a: &a {lifecycle_bindings: {hooks: {ops-actor: {principals: [\"" + opsWho + "\"]}}}}\nb: &b {lifecycle_bindings: null}\n<<: [*a, *b]\n", false},
		{"merge of a non-mapping is ignored", "<<: 5\ntether: {}\n", false},
		{"merge of an unknown alias is a parse error, skipped", "<<: *nope\n", false},
	}
	for _, c := range cases {
		t.Setenv("SUBSTRATE_CONFIG", writeConfig(t, c.text))
		err := nullBindingsInConfigFile()
		if c.refused != (err != nil) {
			t.Errorf("%s: refused=%v (err %v), want refused=%v", c.name, err != nil, err, c.refused)
		}
		// Differential: wherever the config module's own decode succeeds, the walk agrees with it on
		// whether lifecycle_bindings is an explicit null.
		var top map[string]any
		if yaml.Unmarshal([]byte(c.text), &top) == nil {
			v, present := top["lifecycle_bindings"]
			if dropped := present && v == nil; dropped != c.refused {
				t.Errorf("%s: map decode says null=%v, test expects refused=%v", c.name, dropped, c.refused)
			}
		}
		cfg := map[string]any{}
		if !c.refused && strings.Contains(c.text, "principals") {
			cfg["lifecycle_bindings"] = valid
		}
		if _, err := startBus(t, cfg); c.refused == (err == nil) {
			t.Errorf("%s: start err %v, want refused=%v", c.name, err, c.refused)
		}
	}
}

// When the file decodes as map[string]any (what Substrate's config module does) that decode is
// authoritative, so the re-parse never disagrees with Substrate on a decodable file, however deep its
// merge chain: the node walk's depth cap only applies in the fallback for files the map decode refuses.
func TestNullBindingsReparseFollowsTheMapDecode(t *testing.T) {
	chain := func(leaf string, depth int) string {
		var b strings.Builder
		b.WriteString("a0: &a0 {lifecycle_bindings: " + leaf + "}\n")
		for i := 1; i <= depth; i++ {
			fmt.Fprintf(&b, "a%d: &a%d {<<: *a%d}\n", i, i, i-1)
		}
		fmt.Fprintf(&b, "<<: *a%d\n", depth)
		return b.String()
	}
	for _, c := range []struct {
		name, text string
		refused    bool
	}{
		{"null at the end of a 40-deep merge chain", chain("null", 40), true},
		{"valid block at the end of a 40-deep merge chain", chain(`{hooks: {ops-actor: {principals: ["`+opsWho+`"]}}}`, 40), false},
		{"odd keys elsewhere: map decode fails, node walk finds the null", "other: {1: a, [x]: b}\nlifecycle_bindings: null\n", true},
	} {
		var top map[string]any
		mapErr := yaml.Unmarshal([]byte(c.text), &top)
		if mapErr == nil {
			v, present := top["lifecycle_bindings"]
			if (present && v == nil) != c.refused {
				t.Fatalf("%s: map decode null=%v, test expects %v", c.name, present && v == nil, c.refused)
			}
		}
		t.Setenv("SUBSTRATE_CONFIG", writeConfig(t, c.text))
		if err := nullBindingsInConfigFile(); (err != nil) != c.refused {
			t.Errorf("%s (map decode err %v): err %v, want refused=%v", c.name, mapErr, err, c.refused)
		}
	}
}
