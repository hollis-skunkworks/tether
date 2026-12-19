package wsfacts

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// gitRepo makes a real repository at dir with one commit and returns its HEAD.
func gitRepo(t *testing.T, dir string) string {
	t.Helper()
	bin, err := exec.LookPath("git")
	if err != nil {
		t.Skip("git not on PATH")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	git := func(args ...string) string {
		cmd := exec.Command(bin, append([]string{"-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false",
			"-c", "init.defaultBranch=main", "-C", dir}, args...)...)
		for _, kv := range os.Environ() {
			if !strings.HasPrefix(kv, "GIT_") {
				cmd.Env = append(cmd.Env, kv)
			}
		}
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	git("init", "-q")
	writeFile(t, filepath.Join(dir, "README.md"), "hello\n")
	git("add", "README.md")
	git("commit", "-q", "-m", "init")
	return git("rev-parse", "HEAD")
}

func writeFile(t *testing.T, name, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(name), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(name, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

type repoSpec struct{ name, path, commit string }

func writeManifest(t *testing.T, dir string, refreshed time.Time, repos ...repoSpec) []byte {
	t.Helper()
	rs := []map[string]any{}
	for _, r := range repos {
		rs = append(rs, map[string]any{"name": r.name, "remote": "https://github.com/" + r.name + ".git", "path": r.path,
			"ref": "main", "commit": r.commit, "clean": true, "fetched_at": refreshed.Format(time.RFC3339)})
	}
	b, err := json.MarshalIndent(map[string]any{"schema": Schema, "profile": "worker-test", "refreshed_at": refreshed.UTC().Format(time.RFC3339), "repos": rs}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(dir, ManifestName), string(b))
	return b
}

// fixture lays out <root>/worker-test/{mirror-x/, current -> mirror-x} the way mirror_refresh.py
// does, with one clean repo at repos/one. It returns the fact root, the mirror dir and the HEAD.
func fixture(t *testing.T) (root, mirror, head string) {
	t.Helper()
	root = filepath.Join(t.TempDir(), "profiles")
	profile := filepath.Join(root, "worker-test")
	mirror = filepath.Join(profile, "mirror-x")
	head = gitRepo(t, filepath.Join(mirror, "repos", "one"))
	writeFile(t, filepath.Join(mirror, "AGENTS.md"), "SECRET-CONTENT\n")
	if err := os.Symlink("mirror-x", filepath.Join(profile, "current")); err != nil {
		t.Fatal(err)
	}
	return root, mirror, head
}

func observe(t *testing.T, roots []string, source string) Report {
	t.Helper()
	rep, err := Observe(context.Background(), roots, source)
	if err != nil {
		t.Fatalf("observe %s: %v", source, err)
	}
	return rep
}

func TestFreshCleanMirrorMatches(t *testing.T) {
	root, mirror, head := fixture(t)
	refreshed := time.Now().Add(-90 * time.Second)
	data := writeManifest(t, mirror, refreshed, repoSpec{"owner/one", "repos/one", head})
	source := filepath.Join(root, "worker-test", "current")
	rep := observe(t, []string{root}, source)

	wantResolved, _ := filepath.EvalSymlinks(mirror)
	if rep.Source != source || rep.Resolved != wantResolved {
		t.Fatalf("source/resolved: %q %q (want %q)", rep.Source, rep.Resolved, wantResolved)
	}
	if _, err := time.Parse(time.RFC3339, rep.ObservedAt); err != nil {
		t.Fatalf("observed_at %q: %v", rep.ObservedAt, err)
	}
	sum := sha256.Sum256(data)
	m := rep.Mirror
	if !m.Present || m.SHA256 != hex.EncodeToString(sum[:]) || m.Schema != Schema || m.Profile != "worker-test" || m.Error != "" {
		t.Fatalf("mirror: %+v", m)
	}
	if m.AgeSeconds == nil || *m.AgeSeconds < 89 || *m.AgeSeconds > 120 {
		t.Fatalf("age_seconds: %v", m.AgeSeconds)
	}
	if len(m.Repos) != 1 || m.Repos[0] != (ManifestRepo{Name: "owner/one", Path: "repos/one", Ref: "main", Commit: head, Clean: true}) {
		t.Fatalf("manifest repos: %+v", m.Repos)
	}
	if len(rep.Repos) != 1 {
		t.Fatalf("repos: %+v", rep.Repos)
	}
	if a := rep.Repos[0]; a.Name != "owner/one" || a.Path != "repos/one" || a.Head != head || !a.MatchesManifest || a.DirtyCount != 0 || a.Error != "" {
		t.Fatalf("actual: %+v", a)
	}
	// Nothing but the parsed manifest fields: no other file content, and not the remote URL.
	raw, _ := json.Marshal(rep)
	for _, banned := range []string{"SECRET-CONTENT", "hello", "https://", "fetched_at"} {
		if strings.Contains(string(raw), banned) {
			t.Errorf("report leaks %q: %s", banned, raw)
		}
	}
	// status must not have taken or left an index lock.
	if _, err := os.Stat(filepath.Join(mirror, "repos", "one", ".git", "index.lock")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("index.lock left behind: %v", err)
	}
}

func TestDirtyRepo(t *testing.T) {
	root, mirror, head := fixture(t)
	writeManifest(t, mirror, time.Now(), repoSpec{"owner/one", "repos/one", head})
	writeFile(t, filepath.Join(mirror, "repos", "one", "README.md"), "changed\n")
	writeFile(t, filepath.Join(mirror, "repos", "one", "new.txt"), "untracked\n")
	a := observe(t, []string{root}, filepath.Join(root, "worker-test", "current")).Repos[0]
	if a.DirtyCount != 2 || !a.MatchesManifest || a.Head != head || a.Error != "" {
		t.Fatalf("dirty repo: %+v", a)
	}
}

func TestHeadDoesNotMatchManifest(t *testing.T) {
	root, mirror, head := fixture(t)
	other := strings.Repeat("0", 40)
	writeManifest(t, mirror, time.Now(), repoSpec{"owner/one", "repos/one", other})
	rep := observe(t, []string{root}, filepath.Join(root, "worker-test", "current"))
	if a := rep.Repos[0]; a.MatchesManifest || a.Head != head || a.DirtyCount != 0 || a.Error != "" {
		t.Fatalf("mismatch: %+v", a)
	}
	if rep.Mirror.Repos[0].Commit != other {
		t.Fatalf("manifest commit: %+v", rep.Mirror.Repos[0])
	}
}

func TestMissingManifest(t *testing.T) {
	root, _, _ := fixture(t)
	rep := observe(t, []string{root}, filepath.Join(root, "worker-test", "current"))
	if rep.Mirror.Present || rep.Mirror.SHA256 != "" || rep.Mirror.Error != "" || rep.Repos == nil || len(rep.Repos) != 0 || len(rep.Mirror.Repos) != 0 {
		t.Fatalf("missing manifest: %+v", rep)
	}
	raw, _ := json.Marshal(rep)
	if !strings.Contains(string(raw), `"repos":[]`) || !strings.Contains(string(raw), `"present":false`) {
		t.Fatalf("missing manifest json: %s", raw)
	}
}

func TestUnknownSchemaAndBadManifests(t *testing.T) {
	root, mirror, _ := fixture(t)
	source := filepath.Join(root, "worker-test", "current")

	writeFile(t, filepath.Join(mirror, ManifestName), `{"schema":"worker-mirror/2","repos":[{"name":"x","path":"repos/one","commit":"abc"}]}`)
	rep := observe(t, []string{root}, source)
	if !rep.Mirror.Present || rep.Mirror.Schema != "worker-mirror/2" || !strings.Contains(rep.Mirror.Error, "unknown schema") || len(rep.Repos) != 0 || rep.Mirror.SHA256 == "" {
		t.Fatalf("unknown schema: %+v", rep)
	}

	writeFile(t, filepath.Join(mirror, ManifestName), `{not json`)
	if rep := observe(t, []string{root}, source); !rep.Mirror.Present || rep.Mirror.Error == "" || len(rep.Repos) != 0 {
		t.Fatalf("invalid json: %+v", rep)
	}

	// A MIRROR.json that is a link is not followed (it could point anywhere on the host).
	outside := filepath.Join(t.TempDir(), "elsewhere.json")
	writeFile(t, outside, `{"schema":"worker-mirror/1","profile":"LEAKED"}`)
	if err := os.Remove(filepath.Join(mirror, ManifestName)); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(mirror, ManifestName)); err != nil {
		t.Fatal(err)
	}
	rep = observe(t, []string{root}, source)
	raw, _ := json.Marshal(rep)
	if !rep.Mirror.Present || !strings.Contains(rep.Mirror.Error, "not a regular file") || strings.Contains(string(raw), "LEAKED") || rep.Mirror.SHA256 != "" {
		t.Fatalf("linked manifest: %s", raw)
	}
}

func TestSourceOutsideRoots(t *testing.T) {
	root, mirror, head := fixture(t)
	writeManifest(t, mirror, time.Now(), repoSpec{"owner/one", "repos/one", head})
	elsewhere := t.TempDir()
	cases := map[string]string{
		"sibling dir":           elsewhere,
		"dot-dot out of a root": filepath.Join(root, "..", filepath.Base(elsewhere)),
		"parent of the root":    filepath.Dir(root),
		"prefix but not inside": root + "-other",
	}
	if err := os.MkdirAll(root+"-other", 0o755); err != nil {
		t.Fatal(err)
	}
	// A link inside the root that leads out of it is judged by where it resolves.
	if err := os.Symlink(elsewhere, filepath.Join(root, "escape")); err != nil {
		t.Fatal(err)
	}
	cases["link out of the root"] = filepath.Join(root, "escape")
	cases["missing, outside"] = filepath.Join(elsewhere, "nope")
	for name, src := range cases {
		if _, err := Observe(context.Background(), []string{root}, src); !errors.Is(err, ErrOutsideRoots) {
			t.Errorf("%s (%s): %v, want ErrOutsideRoots", name, src, err)
		}
	}
	// A source inside a root that does not exist is not found (only inside a root is that said).
	if _, err := Observe(context.Background(), []string{root}, filepath.Join(root, "worker-test", "gone")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing inside: %v", err)
	}
	// A relative source is invalid.
	for _, src := range []string{"", "profiles/worker-test/current", "./x"} {
		if _, err := Observe(context.Background(), []string{root}, src); !errors.Is(err, ErrInvalid) {
			t.Errorf("relative %q: %v", src, err)
		}
	}
}

func TestSymlinkedCurrentAndRootResolve(t *testing.T) {
	root, mirror, head := fixture(t)
	writeManifest(t, mirror, time.Now(), repoSpec{"owner/one", "repos/one", head})
	// The configured root itself may be a link; it is resolved before the containment check.
	linkRoot := filepath.Join(t.TempDir(), "profiles-link")
	if err := os.Symlink(root, linkRoot); err != nil {
		t.Fatal(err)
	}
	for _, roots := range [][]string{{root}, {linkRoot}, {"/nonexistent-root-for-test", root}} {
		for _, src := range []string{filepath.Join(root, "worker-test", "current"), filepath.Join(linkRoot, "worker-test", "current")} {
			rep := observe(t, roots, src)
			want, _ := filepath.EvalSymlinks(mirror)
			if rep.Resolved != want || len(rep.Repos) != 1 || !rep.Repos[0].MatchesManifest {
				t.Fatalf("roots %v source %s: %+v", roots, src, rep)
			}
		}
	}
}

func TestManifestPathEscapesAreRejectedPerRepo(t *testing.T) {
	root, mirror, head := fixture(t)
	// A real repository right next to the mirror, still inside the fact root: reaching it from the
	// manifest is an escape from the source all the same.
	sibling := filepath.Join(root, "worker-test", "mirror-old", "repos", "two")
	siblingHead := gitRepo(t, sibling)
	if err := os.Symlink(sibling, filepath.Join(mirror, "repos", "link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("../../mirror-old/repos/two", filepath.Join(mirror, "repos", "rel-link")); err != nil {
		t.Fatal(err)
	}
	// A worktree-style .git file pointing at the sibling's git dir, and a clone borrowing its objects.
	writeFile(t, filepath.Join(mirror, "repos", "gitfile", ".git"), "gitdir: "+filepath.Join(sibling, ".git")+"\n")
	gitRepo(t, filepath.Join(mirror, "repos", "alternates"))
	writeFile(t, filepath.Join(mirror, "repos", "alternates", ".git", "objects", "info", "alternates"), filepath.Join(sibling, ".git", "objects")+"\n")
	writeManifest(t, mirror, time.Now(),
		repoSpec{"owner/one", "repos/one", head},
		repoSpec{"esc/dotdot", "../mirror-old/repos/two", siblingHead},
		repoSpec{"esc/deep-dotdot", "repos/../../mirror-old/repos/two", siblingHead},
		repoSpec{"esc/link", "repos/link", siblingHead},
		repoSpec{"esc/rel-link", "repos/rel-link", siblingHead},
		repoSpec{"esc/abs", sibling, siblingHead},
		repoSpec{"bad/empty", "", siblingHead},
		repoSpec{"bad/missing", "repos/missing", siblingHead},
		repoSpec{"bad/not-git", ".", siblingHead},
		repoSpec{"bad/gitfile", "repos/gitfile", siblingHead},
		repoSpec{"bad/alternates", "repos/alternates", siblingHead},
	)
	rep := observe(t, []string{root}, filepath.Join(root, "worker-test", "current"))
	if len(rep.Repos) != 11 || len(rep.Mirror.Repos) != 11 {
		t.Fatalf("repos: %+v", rep.Repos)
	}
	if a := rep.Repos[0]; !a.MatchesManifest || a.Error != "" {
		t.Fatalf("the good repo must still be reported: %+v", a)
	}
	want := map[string]string{
		"esc/dotdot": "escapes the source", "esc/deep-dotdot": "escapes the source",
		"esc/link": "through a link", "esc/rel-link": "through a link", "esc/abs": "relative",
		"bad/empty": "empty", "bad/missing": "does not exist", "bad/not-git": "plain .git directory",
		"bad/gitfile": "plain .git directory", "bad/alternates": "alternates",
	}
	for _, a := range rep.Repos[1:] {
		if a.Error == "" || !strings.Contains(a.Error, want[a.Name]) || a.Head != "" || a.MatchesManifest || a.DirtyCount != 0 {
			t.Errorf("%s: %+v (want error containing %q)", a.Name, a, want[a.Name])
		}
		if a.Head == siblingHead {
			t.Errorf("%s: the escaping repo was read", a.Name)
		}
	}
}

func TestNotConfigured(t *testing.T) {
	root, _, _ := fixture(t)
	for _, roots := range [][]string{nil, {}} {
		if _, err := Observe(context.Background(), roots, filepath.Join(root, "worker-test", "current")); !errors.Is(err, ErrNotConfigured) {
			t.Fatalf("roots %v: %v", roots, err)
		}
	}
}

func TestGitEnvironmentIsIgnored(t *testing.T) {
	root, mirror, head := fixture(t)
	writeManifest(t, mirror, time.Now(), repoSpec{"owner/one", "repos/one", head})
	// A GIT_DIR in the host's environment must not redirect the lookup to another repository.
	other := filepath.Join(t.TempDir(), "other")
	gitRepo(t, other)
	t.Setenv("GIT_DIR", filepath.Join(other, ".git"))
	if a := observe(t, []string{root}, filepath.Join(root, "worker-test", "current")).Repos[0]; a.Head != head || !a.MatchesManifest {
		t.Fatalf("GIT_DIR leaked into the lookup: %+v", a)
	}
}

func TestWithin(t *testing.T) {
	for _, c := range []struct {
		root, path string
		want       bool
	}{
		{"/a/b", "/a/b", true}, {"/a/b", "/a/b/c", true}, {"/a/b", "/a/bc", false}, {"/a/b", "/a", false},
		{"/a/b", "/a/b/..c", true}, {"/a/b", "/x", false}, {"/", "/anything", true},
	} {
		if got := within(c.root, c.path); got != c.want {
			t.Errorf("within(%q, %q) = %v", c.root, c.path, got)
		}
	}
}
