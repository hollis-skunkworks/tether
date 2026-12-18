package workspace

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"syscall"
	"testing"
)

func TestNewWorkspaceLayoutAndLoad(t *testing.T) {
	base := tempBase(t)
	res, err := Prepare(base, "seat.abc123", Request{Mode: ModeNew}, nil)
	if err != nil {
		t.Fatal(err)
	}
	l := LayoutFor(base, "seat.abc123")
	if res.Layout != l {
		t.Fatalf("layout %+v, want %+v", res.Layout, l)
	}
	if res.SourceDigest != "" || res.ResourcesDigest != "" || res.Revision != "" || res.Files != 0 {
		t.Fatalf("empty workspace has %+v", res)
	}
	if got := perm(t, l.Root); got != 0o500 {
		t.Errorf("root mode %o, want 500", got)
	}
	for _, d := range []string{l.Work, l.Scratch, l.Home, l.Runtime, l.Config} {
		if got := perm(t, d); got != 0o700 {
			t.Errorf("%s mode %o, want 700", d, got)
		}
	}
	if got := perm(t, l.ReadOnly); got != 0o555 {
		t.Errorf("ro mode %o, want 555", got)
	}
	if got := perm(t, filepath.Join(l.Root, "workspace.json")); got != 0o600 {
		t.Errorf("workspace.json mode %o, want 600", got)
	}
	p := res.Protection
	if p.Mechanism != MechanismFileMode || p.Enforced || p.Note == "" || !slices.Contains(p.Paths, "ro") {
		t.Errorf("protection %+v is not an honest file-mode report", p)
	}
	// Work is the agent's: writable.
	writeFile(t, filepath.Join(l.Work, "x"), "x", 0o644)

	got, err := Load(base, "seat.abc123")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, res) {
		t.Fatalf("Load = %+v\nwant %+v", got, res)
	}
}

func TestPrepareExistingRootIsErrExistsAndKeepsIt(t *testing.T) {
	base := tempBase(t)
	src := sampleSource(t)
	first, err := Prepare(base, "s1", Request{Mode: ModePrepared, Source: src}, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = Prepare(base, "s1", Request{Mode: ModeNew}, nil)
	if !errors.Is(err, ErrExists) {
		t.Fatalf("second Prepare: %v, want ErrExists", err)
	}
	if got := readFile(t, filepath.Join(first.Work, "README.md")); got != "hello\n" {
		t.Fatalf("first workspace changed: %q", got)
	}
}

func TestPreparedTwiceGivesSeparateWritableWorkAndSameDigest(t *testing.T) {
	base := tempBase(t)
	src := sampleSource(t)
	a, err := Prepare(base, "a", Request{Mode: ModePrepared, Source: src}, nil)
	if err != nil {
		t.Fatal(err)
	}
	b, err := Prepare(base, "b", Request{Mode: ModePrepared, Source: src}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if a.SourceDigest == "" || a.SourceDigest != b.SourceDigest {
		t.Fatalf("digests %q and %q, want equal and set", a.SourceDigest, b.SourceDigest)
	}
	if want, _ := TreeDigest(src); a.SourceDigest != want {
		t.Fatalf("SourceDigest %s, source tree digest %s", a.SourceDigest, want)
	}
	if a.Work == b.Work {
		t.Fatal("same Work dir")
	}
	if a.Files != 3 || a.Bytes != int64(len("hello\n#!/bin/sh\necho hi\nguide\n")) {
		t.Errorf("files %d bytes %d", a.Files, a.Bytes)
	}
	// Read-only source files are owner-writable in Work; exec bits are kept.
	if got := perm(t, filepath.Join(a.Work, "docs", "guide.md")); got != 0o644 {
		t.Errorf("guide.md mode %o, want 644", got)
	}
	if got := perm(t, filepath.Join(a.Work, "bin", "run.sh")); got != 0o755 {
		t.Errorf("run.sh mode %o, want 755", got)
	}
	if tgt, err := os.Readlink(filepath.Join(a.Work, "docs", "readme-link")); err != nil || tgt != "../README.md" {
		t.Errorf("in-tree symlink: %q %v", tgt, err)
	}
	if fi, err := os.Stat(filepath.Join(a.Work, "empty")); err != nil || !fi.IsDir() {
		t.Errorf("empty dir not planted: %v", err)
	}
	// Writes are private to each workspace and never reach the source.
	writeFile(t, filepath.Join(a.Work, "README.md"), "changed in a\n", 0o644)
	writeFile(t, filepath.Join(a.Work, "docs", "guide.md"), "changed\n", 0o644)
	if got := readFile(t, filepath.Join(b.Work, "README.md")); got != "hello\n" {
		t.Errorf("b sees a's write: %q", got)
	}
	if got := readFile(t, filepath.Join(src, "README.md")); got != "hello\n" {
		t.Errorf("source changed: %q", got)
	}
}

func TestPreparedRefusesUnsafeSources(t *testing.T) {
	cases := map[string]func(t *testing.T, src string) string{
		"escaping relative symlink": func(t *testing.T, src string) string {
			symlink(t, "../../etc", filepath.Join(src, "sub", "bad"))
			return "sub/bad"
		},
		"absolute symlink": func(t *testing.T, src string) string {
			symlink(t, filepath.Join(src, "README.md"), filepath.Join(src, "abs"))
			return "abs"
		},
		"escape through a chain of in-tree links": func(t *testing.T, src string) string {
			symlink(t, "..", filepath.Join(src, "sub", "up")) // resolves to the root: fine
			symlink(t, "sub/up/..", filepath.Join(src, "zz")) // root/.. : out
			return "zz"
		},
		"fifo": func(t *testing.T, src string) string {
			if err := syscall.Mkfifo(filepath.Join(src, "pipe"), 0o644); err != nil {
				t.Skip("mkfifo:", err)
			}
			return "pipe"
		},
	}
	for name, setup := range cases {
		t.Run(name, func(t *testing.T) {
			base := tempBase(t)
			src := sampleSource(t)
			bad := setup(t, src)
			_, err := Prepare(base, "s", Request{Mode: ModePrepared, Source: src}, nil)
			if !errors.Is(err, ErrInvalid) {
				t.Fatalf("err %v, want ErrInvalid", err)
			}
			if !strings.Contains(err.Error(), bad) {
				t.Fatalf("error %q does not name %s", err, bad)
			}
		})
	}
}

func TestPreparedInTreeLinkChainIsKept(t *testing.T) {
	base := tempBase(t)
	src := sampleSource(t)
	symlink(t, "..", filepath.Join(src, "sub", "up"))
	symlink(t, "sub/up/README.md", filepath.Join(src, "via-chain"))
	symlink(t, "missing/file", filepath.Join(src, "dangling-inside"))
	res, err := Prepare(base, "s", Request{Mode: ModePrepared, Source: src}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := readFile(t, filepath.Join(res.Work, "via-chain")); got != "hello\n" {
		t.Fatalf("via-chain reads %q", got)
	}
}

func TestPreparedLimits(t *testing.T) {
	src := sampleSource(t)
	for name, lim := range map[string]Limits{
		"files":    {MaxFiles: 3},
		"bytes":    {MaxBytes: 10},
		"per-file": {MaxFileBytes: 8},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Prepare(tempBase(t), "s", Request{Mode: ModePrepared, Source: src, Limits: lim}, nil)
			if !errors.Is(err, ErrInvalid) || !errors.Is(err, ErrTooLarge) {
				t.Fatalf("err %v, want ErrTooLarge (an ErrInvalid)", err)
			}
		})
	}
}

func TestExcludeSkipsEntriesAndChangesDigest(t *testing.T) {
	src := sampleSource(t)
	writeFile(t, filepath.Join(src, ".homes", "u", "secret"), "s", 0o600)
	writeFile(t, filepath.Join(src, "ops.token"), "t", 0o600)
	writeFile(t, filepath.Join(src, "deep", "x.token"), "t", 0o600)
	// An escaping symlink inside an excluded directory, and one excluded by name, are
	// skipped rather than refused.
	symlink(t, "/etc/passwd", filepath.Join(src, ".homes", "u", "escape"))
	symlink(t, "../../outside", filepath.Join(src, "link.token"))

	base := tempBase(t)
	if _, err := Prepare(base, "full", Request{Mode: ModePrepared, Source: src}, nil); !errors.Is(err, ErrInvalid) {
		t.Fatalf("full copy with escaping links: %v, want ErrInvalid", err)
	}
	// Without the escaping links, compare full and filtered copies.
	src2 := sampleSource(t)
	writeFile(t, filepath.Join(src2, ".homes", "u", "secret"), "s", 0o600)
	writeFile(t, filepath.Join(src2, "ops.token"), "t", 0o600)
	writeFile(t, filepath.Join(src2, "deep", "x.token"), "t", 0o600)
	full, err := Prepare(base, "full2", Request{Mode: ModePrepared, Source: src2}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ex := []string{".homes", "*.token"}
	filtered, err := Prepare(base, "filtered", Request{Mode: ModePrepared, Source: src2, Exclude: ex}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{".homes", "ops.token", "deep/x.token"} {
		if _, err := os.Lstat(filepath.Join(filtered.Work, p)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s planted despite exclude (%v)", p, err)
		}
	}
	if _, err := os.Stat(filepath.Join(filtered.Work, "deep")); err != nil {
		t.Errorf("deep/ should remain: %v", err)
	}
	if full.SourceDigest == filtered.SourceDigest {
		t.Fatal("filtered copy has the full copy's digest")
	}
	if want, _ := TreeDigest(filtered.Work); filtered.SourceDigest != want {
		t.Fatal("digest does not cover exactly what was planted")
	}

	// The escaping links are fine once excluded.
	res, err := Prepare(base, "filtered-escapes", Request{Mode: ModePrepared, Source: src, Exclude: ex}, nil)
	if err != nil {
		t.Fatalf("excluded escaping symlinks refused: %v", err)
	}
	if res.SourceDigest != filtered.SourceDigest {
		t.Error("same filtered content, different digest")
	}

	// Exclude applies to staged copies too.
	st, _ := openStore(t)
	tb := mkTar(t,
		tarEntry{name: "keep.txt", body: "k"},
		tarEntry{name: ".homes/u/secret", body: "s"},
		tarEntry{name: "a.token", body: "t"},
		tarEntry{name: "bad.token", typ: '2', link: "../../x"},
	)
	if _, err := st.Put(strings.NewReader(string(tb)), sha(tb)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("store accepted an escaping link: %v", err)
	}
	tb = mkTar(t,
		tarEntry{name: "keep.txt", body: "k"},
		tarEntry{name: ".homes/u/secret", body: "s"},
		tarEntry{name: "a.token", body: "t"},
	)
	s, err := st.Put(strings.NewReader(string(tb)), sha(tb))
	if err != nil {
		t.Fatal(err)
	}
	sr, err := Prepare(base, "staged-ex", Request{Mode: ModeStaged, Staging: s.Ref, Exclude: ex}, st)
	if err != nil {
		t.Fatal(err)
	}
	ents, _ := os.ReadDir(sr.Work)
	if len(ents) != 1 || ents[0].Name() != "keep.txt" {
		t.Fatalf("staged exclude planted %v", ents)
	}
	if sr.SourceDigest == s.TreeDigest {
		t.Fatal("filtered staged copy has the full tree digest")
	}
}

func TestBadExcludePatternIsInvalid(t *testing.T) {
	base := tempBase(t)
	_, err := Prepare(base, "s", Request{Mode: ModeNew, Exclude: []string{"[x"}}, nil)
	if !errors.Is(err, ErrInvalid) {
		t.Fatalf("err %v", err)
	}
	if _, err := os.Lstat(filepath.Join(base, "s")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("root created for an invalid request")
	}
}

func TestRequireEnforcedFailsBeforeCreatingAnything(t *testing.T) {
	base := filepath.Join(tempBase(t), "not-yet")
	_, err := Prepare(base, "s", Request{Mode: ModeNew, RequireEnforced: true}, nil)
	if !errors.Is(err, ErrProtectionUnsupported) {
		t.Fatalf("err %v, want ErrProtectionUnsupported", err)
	}
	if _, err := os.Lstat(base); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("base was created: %v", err)
	}
}

func TestRootRenameIsRefused(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory modes")
	}
	base := tempBase(t)
	res, err := Prepare(base, "s", Request{Mode: ModeNew}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range []string{res.Work, res.ReadOnly, res.Home} {
		err := os.Rename(d, d+".moved")
		if !errors.Is(err, syscall.EACCES) {
			t.Errorf("rename %s: %v, want EACCES", filepath.Base(d), err)
		}
	}
	if err := os.Mkdir(filepath.Join(res.Root, "new"), 0o700); !errors.Is(err, syscall.EACCES) {
		t.Errorf("mkdir in root: %v, want EACCES", err)
	}
}

func TestResourcesAreReadOnlyAndVerified(t *testing.T) {
	base := tempBase(t)
	guides := sampleSource(t)
	assignment := filepath.Join(t.TempDir(), "assignment.md")
	writeFile(t, assignment, "do the thing\n", 0o644)
	res, err := Prepare(base, "s", Request{Mode: ModeNew, Resources: []Resource{
		{Name: "guides", Source: guides},
		{Name: "assignment.md", Source: assignment},
	}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.ResourcesDigest == "" || res.SourceDigest != "" {
		t.Fatalf("digests %+v", res)
	}
	if got := readFile(t, filepath.Join(res.ReadOnly, "assignment.md")); got != "do the thing\n" {
		t.Fatalf("assignment %q", got)
	}
	for _, p := range []string{"assignment.md", "guides/README.md", "guides/bin/run.sh"} {
		if got := perm(t, filepath.Join(res.ReadOnly, p)); got != 0o444 {
			t.Errorf("%s mode %o, want 444", p, got)
		}
	}
	for _, p := range []string{"", "guides", "guides/bin"} {
		if got := perm(t, filepath.Join(res.ReadOnly, p)); got != 0o555 {
			t.Errorf("ro/%s mode %o, want 555", p, got)
		}
	}
	if os.Geteuid() != 0 {
		if err := os.WriteFile(filepath.Join(res.ReadOnly, "assignment.md"), []byte("x"), 0o644); err == nil {
			t.Error("wrote a read-only resource without chmod")
		}
	}

	rep, err := Verify(res)
	if err != nil || !rep.Intact || len(rep.Changed) != 0 {
		t.Fatalf("fresh Verify: %+v %v", rep, err)
	}

	// A same-uid agent can undo the modes; Verify notices the change.
	f := filepath.Join(res.ReadOnly, "guides", "README.md")
	if err := os.Chmod(filepath.Join(res.ReadOnly, "guides"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(f, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f, []byte("tampered\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(res.ReadOnly, "guides", "added"), "new", 0o644)
	if err := os.Remove(filepath.Join(res.ReadOnly, "guides", "docs", "readme-link")); err == nil {
		t.Fatal("removed from a 0555 dir")
	}
	rep, err = Verify(res)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Intact {
		t.Fatal("Verify missed a modified resource")
	}
	if want := []string{"guides/README.md", "guides/added"}; !reflect.DeepEqual(rep.Changed, want) {
		t.Fatalf("Changed %v, want %v", rep.Changed, want)
	}
}

func TestStagedWorkAndResources(t *testing.T) {
	st, _ := openStore(t)
	tb := mkTar(t,
		tarEntry{name: "./", typ: '5'},
		tarEntry{name: "src/main.go", body: "package main\n"},
		tarEntry{name: "run.sh", body: "#!/bin/sh\n", mode: 0o755},
		tarEntry{name: "link", typ: '2', link: "src/main.go"},
		tarEntry{name: "hard", typ: '1', link: "src/main.go"},
		tarEntry{name: "emptydir/", typ: '5'},
	)
	s, err := st.Put(strings.NewReader(string(tb)), sha(tb))
	if err != nil {
		t.Fatal(err)
	}
	if s.Files != 3 || s.Bytes != int64(2*len("package main\n")+len("#!/bin/sh\n")) {
		t.Errorf("staged counts %+v", s)
	}
	_, tree, err := st.Get(s.Ref)
	if err != nil {
		t.Fatal(err)
	}
	if got := perm(t, filepath.Join(tree, "src", "main.go")); got&0o222 != 0 {
		t.Errorf("staged file writable: %o", got)
	}
	if got := perm(t, filepath.Join(tree, "run.sh")); got != 0o555 {
		t.Errorf("staged exec mode %o, want 555", got)
	}

	gd := filepath.Join(t.TempDir(), "guide.md")
	writeFile(t, gd, "guide", 0o644)
	base := tempBase(t)
	res, err := Prepare(base, "s", Request{Mode: ModeStaged, Staging: s.Ref, Resources: []Resource{
		{Name: "boot", Staging: s.Ref},
		{Name: "guide.md", Source: gd},
	}}, st)
	if err != nil {
		t.Fatal(err)
	}
	if res.SourceDigest != s.TreeDigest {
		t.Fatalf("SourceDigest %s, staged tree %s", res.SourceDigest, s.TreeDigest)
	}
	if got := readFile(t, filepath.Join(res.Work, "link")); got != "package main\n" {
		t.Errorf("link reads %q", got)
	}
	if got := perm(t, filepath.Join(res.Work, "run.sh")); got != 0o755 {
		t.Errorf("work run.sh mode %o, want 755", got)
	}
	writeFile(t, filepath.Join(res.Work, "src", "main.go"), "changed", 0o644)
	if got := readFile(t, filepath.Join(tree, "src", "main.go")); got != "package main\n" {
		t.Fatal("a write in Work reached the staged tree")
	}
	if got := readFile(t, filepath.Join(res.ReadOnly, "boot", "src", "main.go")); got != "package main\n" {
		t.Errorf("staged resource %q", got)
	}

	if _, err := Prepare(base, "missing", Request{Mode: ModeStaged, Staging: "stg_0123456789abcdef0123456789abcdef"}, st); !errors.Is(err, ErrNotFound) {
		t.Errorf("unknown ref: %v", err)
	}
	if _, err := Prepare(base, "noref", Request{Mode: ModeStaged, Staging: s.Ref}, nil); !errors.Is(err, ErrInvalid) {
		t.Errorf("no store: %v", err)
	}
}

func TestInvalidRequests(t *testing.T) {
	src := sampleSource(t)
	for name, req := range map[string]Request{
		"no mode":              {},
		"new with source":      {Mode: ModeNew, Source: src},
		"prepared relative":    {Mode: ModePrepared, Source: "src"},
		"prepared missing":     {Mode: ModePrepared, Source: filepath.Join(src, "nope")},
		"prepared file":        {Mode: ModePrepared, Source: filepath.Join(src, "README.md")},
		"bad resource name":    {Mode: ModeNew, Resources: []Resource{{Name: "../x", Source: src}}},
		"resource both":        {Mode: ModeNew, Resources: []Resource{{Name: "x", Source: src, Staging: "stg_x"}}},
		"resource twice":       {Mode: ModeNew, Resources: []Resource{{Name: "x", Source: src}, {Name: "x", Source: src}}},
		"staged resource only": {Mode: ModeNew, Resources: []Resource{{Name: "x", Staging: "stg_0123456789abcdef0123456789abcdef"}}},
	} {
		t.Run(name, func(t *testing.T) {
			base := tempBase(t)
			if _, err := Prepare(base, "s", req, nil); !errors.Is(err, ErrInvalid) {
				t.Fatalf("err %v, want ErrInvalid", err)
			}
			if _, err := os.Lstat(filepath.Join(base, "s")); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("root created for an invalid request")
			}
		})
	}
	if _, err := Prepare(tempBase(t), "../escape", Request{Mode: ModeNew}, nil); !errors.Is(err, ErrInvalid) {
		t.Fatalf("bad session name: %v", err)
	}
}

func TestEnvOverridesExisting(t *testing.T) {
	res := Result{Layout: LayoutFor("/w", "s")}
	env := res.Env([]string{"HOME=/home/someone", "PATH=/usr/bin", "TMPDIR=/tmp", "XDG_CONFIG_HOME=/x", "TETHER_WORKSPACE=/old", "HOME=/again"})
	got := map[string][]string{}
	for _, kv := range env {
		k, v, _ := strings.Cut(kv, "=")
		got[k] = append(got[k], v)
	}
	want := map[string]string{
		"HOME":             "/w/s/home",
		"PATH":             "/usr/bin",
		"TMPDIR":           "/w/s/scratch/tmp",
		"XDG_CONFIG_HOME":  "/w/s/config",
		"XDG_CACHE_HOME":   "/w/s/scratch/cache",
		"XDG_DATA_HOME":    "/w/s/home/.local/share",
		"XDG_STATE_HOME":   "/w/s/home/.local/state",
		"TETHER_WORKSPACE": "/w/s/work",
		"TETHER_RESOURCES": "/w/s/ro",
	}
	for k, v := range want {
		if len(got[k]) != 1 || got[k][0] != v {
			t.Errorf("%s = %v, want [%s]", k, got[k], v)
		}
	}
	if len(env) != len(want) {
		t.Errorf("env has %d entries: %v", len(env), env)
	}
}

func TestEnvDirectoriesExist(t *testing.T) {
	res, err := Prepare(tempBase(t), "s", Request{Mode: ModeNew}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, kv := range res.Env(nil) {
		_, v, _ := strings.Cut(kv, "=")
		if fi, err := os.Stat(v); err != nil || !fi.IsDir() {
			t.Errorf("%s: %v", kv, err)
		}
	}
}

func TestRuntimeEnvAndSeed(t *testing.T) {
	l := LayoutFor("/w", "s")
	if got := RuntimeEnv("claude", l); !reflect.DeepEqual(got, map[string]string{"CLAUDE_CONFIG_DIR": "/w/s/runtime/claude"}) {
		t.Errorf("claude %v", got)
	}
	if got := RuntimeEnv("codex", l); !reflect.DeepEqual(got, map[string]string{"CODEX_HOME": "/w/s/runtime/codex"}) {
		t.Errorf("codex %v", got)
	}
	for _, a := range []string{"gemini", "agy", "unknown"} {
		if got := RuntimeEnv(a, l); got == nil || len(got) != 0 {
			t.Errorf("%s %v, want empty map", a, got)
		}
	}

	res, err := Prepare(tempBase(t), "s", Request{Mode: ModeNew}, nil)
	if err != nil {
		t.Fatal(err)
	}
	host := t.TempDir()
	auth := filepath.Join(host, "auth.json")
	writeFile(t, auth, `{"token":"secret-value"}`, 0o644)
	shared := filepath.Join(host, "shared.db")
	writeFile(t, shared, "db", 0o644)

	env, err := EnsureRuntime(res.Layout, "codex")
	if err != nil || env["CODEX_HOME"] != filepath.Join(res.Runtime, "codex") {
		t.Fatalf("EnsureRuntime %v %v", env, err)
	}
	err = Seed(res.Layout, "codex", []SeedFile{
		{Source: auth, Target: "auth.json"},
		{Source: shared, Target: "state/shared.db", Link: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(res.Runtime, "codex", "auth.json")
	if got := perm(t, dst); got != 0o600 {
		t.Errorf("seeded copy mode %o, want 600", got)
	}
	if got := readFile(t, dst); got != `{"token":"secret-value"}` {
		t.Errorf("seeded copy %q", got)
	}
	if tgt, err := os.Readlink(filepath.Join(res.Runtime, "codex", "state", "shared.db")); err != nil || tgt != shared {
		t.Errorf("seeded link %q %v", tgt, err)
	}
	// Re-seeding replaces the copy.
	writeFile(t, auth, `{"token":"rotated"}`, 0o644)
	if err := Seed(res.Layout, "codex", []SeedFile{{Source: auth, Target: "auth.json"}}); err != nil {
		t.Fatal(err)
	}
	if got := readFile(t, dst); got != `{"token":"rotated"}` {
		t.Errorf("reseeded %q", got)
	}
	// Nothing about the seed lands in workspace.json.
	if data := readFile(t, filepath.Join(res.Root, "workspace.json")); strings.Contains(data, "secret") || strings.Contains(data, "auth.json") {
		t.Error("workspace.json mentions a seed")
	}

	for _, bad := range []SeedFile{
		{Source: auth, Target: "../escape"},
		{Source: auth, Target: "/abs"},
		{Source: auth, Target: "a/../../b"},
		{Source: "relative", Target: "x"},
		{Source: host, Target: "dir"},
	} {
		err := Seed(res.Layout, "codex", []SeedFile{bad})
		if !errors.Is(err, ErrInvalid) {
			t.Errorf("seed %+v: %v, want ErrInvalid", bad, err)
		} else if strings.Contains(err.Error(), "secret") {
			t.Errorf("error leaks contents: %v", err)
		}
	}
	if err := Seed(res.Layout, "../x", nil); !errors.Is(err, ErrInvalid) {
		t.Errorf("bad adapter: %v", err)
	}
}

func TestGitRevision(t *testing.T) {
	git, err := exec.LookPath("git")
	if err != nil {
		t.Skip("git not on PATH")
	}
	src := sampleSource(t)
	run := func(args ...string) string {
		t.Helper()
		cmd := exec.Command(git, append([]string{"-C", src}, args...)...)
		cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1",
			"GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.invalid", "GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.invalid")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	run("init", "-q", "-b", "main")
	run("add", ".")
	run("commit", "-q", "-m", "init")
	head := run("rev-parse", "HEAD")

	res, err := Prepare(tempBase(t), "s", Request{Mode: ModePrepared, Source: src}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.Revision != head {
		t.Fatalf("Revision %q, want %q", res.Revision, head)
	}
	if fi, err := os.Stat(filepath.Join(res.Work, ".git", "HEAD")); err != nil || !fi.Mode().IsRegular() {
		t.Fatalf(".git not copied: %v", err)
	}

	// Without git: loose ref, then packed ref, then a detached HEAD.
	if got := readGitHead(src); got != head {
		t.Errorf("loose ref: %q", got)
	}
	run("pack-refs", "--all", "--prune")
	if _, err := os.Stat(filepath.Join(src, ".git", "refs", "heads", "main")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("ref not packed")
	}
	if got := readGitHead(src); got != head {
		t.Errorf("packed ref: %q", got)
	}
	run("checkout", "-q", "--detach")
	if got := readGitHead(src); got != head {
		t.Errorf("detached: %q", got)
	}
	// Not a checkout: no revision.
	if got := gitRevision(t.TempDir()); got != "" {
		t.Errorf("non-repo revision %q", got)
	}
}
