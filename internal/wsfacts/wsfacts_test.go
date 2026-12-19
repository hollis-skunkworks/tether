package wsfacts

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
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
	if a := rep.Repos[0]; a.Name != "owner/one" || a.Path != "repos/one" || a.Head != head || !a.MatchesManifest || a.Dirty != 0 || a.Error != "" ||
		a.Hooks != 0 || a.Alternates || a.RemoteURLHasUserinfo {
		t.Fatalf("actual: %+v", a)
	}
	if !rep.Complete {
		t.Fatalf("a clean fresh mirror is complete: %+v", rep)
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
	rep := observe(t, []string{root}, filepath.Join(root, "worker-test", "current"))
	if a := rep.Repos[0]; a.Dirty != 2 || !a.MatchesManifest || a.Head != head || a.Error != "" {
		t.Fatalf("dirty repo: %+v", a)
	}
	if !rep.Complete {
		t.Fatal("a dirty repo is still a complete answer")
	}
	raw, _ := json.Marshal(rep)
	if !strings.Contains(string(raw), `"dirty":2`) || strings.Contains(string(raw), "dirty_count") {
		t.Fatalf("dirty field: %s", raw)
	}
}

func TestHeadDoesNotMatchManifest(t *testing.T) {
	root, mirror, head := fixture(t)
	other := strings.Repeat("0", 40)
	writeManifest(t, mirror, time.Now(), repoSpec{"owner/one", "repos/one", other})
	rep := observe(t, []string{root}, filepath.Join(root, "worker-test", "current"))
	if a := rep.Repos[0]; a.MatchesManifest || a.Head != head || a.Dirty != 0 || a.Error != "" {
		t.Fatalf("mismatch: %+v", a)
	}
	if rep.Mirror.Repos[0].Commit != other {
		t.Fatalf("manifest commit: %+v", rep.Mirror.Repos[0])
	}
}

func TestMissingManifest(t *testing.T) {
	root, _, _ := fixture(t)
	rep := observe(t, []string{root}, filepath.Join(root, "worker-test", "current"))
	if rep.Mirror.Present || rep.Complete || rep.Mirror.SHA256 != "" || rep.Mirror.Error != "" || rep.Repos == nil || len(rep.Repos) != 0 || len(rep.Mirror.Repos) != 0 {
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
	if !rep.Mirror.Present || rep.Complete || rep.Mirror.Schema != "worker-mirror/2" || !strings.Contains(rep.Mirror.Error, "unknown schema") || len(rep.Repos) != 0 || rep.Mirror.SHA256 == "" {
		t.Fatalf("unknown schema: %+v", rep)
	}

	writeFile(t, filepath.Join(mirror, ManifestName), `{not json`)
	if rep := observe(t, []string{root}, source); !rep.Mirror.Present || rep.Complete || rep.Mirror.Error == "" || len(rep.Repos) != 0 {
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
	if rep.Complete {
		t.Fatal("a mirror with a refused repo is not complete")
	}
	for _, a := range rep.Repos {
		if a.Alternates != (a.Name == "bad/alternates") {
			t.Errorf("%s: alternates %v", a.Name, a.Alternates)
		}
	}
	want := map[string]string{
		"esc/dotdot": "escapes the source", "esc/deep-dotdot": "escapes the source",
		"esc/link": "through a link", "esc/rel-link": "through a link", "esc/abs": "relative",
		"bad/empty": "empty", "bad/missing": "does not exist", "bad/not-git": "plain .git directory",
		"bad/gitfile": "plain .git directory", "bad/alternates": "alternates",
	}
	for _, a := range rep.Repos[1:] {
		if a.Error == "" || !strings.Contains(a.Error, want[a.Name]) || a.Head != "" || a.MatchesManifest || a.Dirty != 0 {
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

// gitIn runs git in dir with the test's environment (minus GIT_*), as a host user would.
func gitIn(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false", "-C", dir}, args...)...)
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

// filterRepo makes repos/one use a clean filter named filter (.gitattributes, committed while the
// filter is undefined) and leaves data.txt modified at the same size with a new mtime, so a status
// has to run the filter to compare it. It returns the repo dir.
func filterRepo(t *testing.T, mirror, filter string) string {
	t.Helper()
	repo := filepath.Join(mirror, "repos", "one")
	writeFile(t, filepath.Join(repo, ".gitattributes"), "*.txt filter="+filter+"\n")
	writeFile(t, filepath.Join(repo, "data.txt"), "hello\n")
	gitIn(t, repo, "add", ".gitattributes", "data.txt")
	gitIn(t, repo, "commit", "-q", "-m", "attrs")
	writeFile(t, filepath.Join(repo, "data.txt"), "HELLO\n")
	later := time.Now().Add(2 * time.Second)
	if err := os.Chtimes(filepath.Join(repo, "data.txt"), later, later); err != nil {
		t.Fatal(err)
	}
	return repo
}

func exists(name string) bool { _, err := os.Lstat(name); return err == nil }

func TestLocalFilterConfigIsRefusedAndNeverRuns(t *testing.T) {
	root, mirror, _ := fixture(t)
	repo := filterRepo(t, mirror, "x")
	head := gitIn(t, repo, "rev-parse", "HEAD")
	marker := filepath.Join(t.TempDir(), "filter-ran")
	gitIn(t, repo, "config", "--local", "filter.x.clean", "touch '"+marker+"' && cat")
	writeManifest(t, mirror, time.Now(), repoSpec{"owner/one", "repos/one", head})
	rep := observe(t, []string{root}, filepath.Join(root, "worker-test", "current"))
	if exists(marker) {
		t.Fatal("the repo's clean filter ran")
	}
	a := rep.Repos[0]
	if a.Error != "local git config has filter.x.clean; refusing" || a.MatchesManifest || a.Head != "" || a.Dirty != 0 || rep.Complete {
		t.Fatalf("filter repo: %+v complete=%v", a, rep.Complete)
	}
	// Positive control: a plain status by the host user does run the filter.
	gitIn(t, repo, "status", "--porcelain")
	if !exists(marker) {
		t.Fatal("control: git status did not run the filter, so this test proves nothing")
	}
}

func TestLocalIncludeIsRefused(t *testing.T) {
	root, mirror, head := fixture(t)
	repo := filepath.Join(mirror, "repos", "one")
	other := filepath.Join(t.TempDir(), "other.gitconfig")
	writeFile(t, other, "[core]\n\tbare = false\n")
	gitIn(t, repo, "config", "--local", "include.path", other)
	writeManifest(t, mirror, time.Now(), repoSpec{"owner/one", "repos/one", head})
	rep := observe(t, []string{root}, filepath.Join(root, "worker-test", "current"))
	if a := rep.Repos[0]; a.Error != "local git config has include.path; refusing" || a.MatchesManifest || rep.Complete {
		t.Fatalf("include repo: %+v", a)
	}
}

func TestGlobalConfigIsIgnored(t *testing.T) {
	root, mirror, _ := fixture(t)
	repo := filterRepo(t, mirror, "g")
	head := gitIn(t, repo, "rev-parse", "HEAD")
	writeManifest(t, mirror, time.Now(), repoSpec{"owner/one", "repos/one", head})
	// A host-wide filter (git-lfs installs one in the global config) must not run during status.
	home := t.TempDir()
	marker := filepath.Join(t.TempDir(), "global-filter-ran")
	writeFile(t, filepath.Join(home, ".gitconfig"), "[filter \"g\"]\n\tclean = touch '"+marker+"' && cat\n")
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, ".config"))
	rep := observe(t, []string{root}, filepath.Join(root, "worker-test", "current"))
	if a := rep.Repos[0]; a.Error != "" || a.Head != head || a.Dirty != 1 || !rep.Complete {
		t.Fatalf("repo: %+v", a)
	}
	if exists(marker) {
		t.Fatal("the global clean filter ran")
	}
	gitIn(t, repo, "status", "--porcelain")
	if !exists(marker) {
		t.Fatal("control: git status did not run the global filter, so this test proves nothing")
	}
}

func TestHooksCount(t *testing.T) {
	root, mirror, head := fixture(t)
	hooks := filepath.Join(mirror, "repos", "one", ".git", "hooks")
	writeFile(t, filepath.Join(hooks, "pre-commit"), "#!/bin/sh\nexit 0\n")
	writeFile(t, filepath.Join(hooks, "post-checkout"), "#!/bin/sh\nexit 0\n")
	writeFile(t, filepath.Join(hooks, "extra.sample"), "#!/bin/sh\n")
	writeManifest(t, mirror, time.Now(), repoSpec{"owner/one", "repos/one", head})
	rep := observe(t, []string{root}, filepath.Join(root, "worker-test", "current"))
	if a := rep.Repos[0]; a.Hooks != 2 || a.Error != "" || !a.MatchesManifest || !rep.Complete {
		t.Fatalf("hooks: %+v", a)
	}
	// A hooks directory that is a link is not followed: the repo is refused.
	if err := os.RemoveAll(hooks); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(t.TempDir(), hooks); err != nil {
		t.Fatal(err)
	}
	rep = observe(t, []string{root}, filepath.Join(root, "worker-test", "current"))
	if a := rep.Repos[0]; !strings.Contains(a.Error, "hooks is not a plain directory") || a.MatchesManifest || rep.Complete {
		t.Fatalf("linked hooks: %+v", a)
	}
}

func TestRemoteURLUserinfo(t *testing.T) {
	for i, c := range []struct {
		url  string
		want bool
	}{
		{"https://x-access-token:SECRETTOKEN@github.com/owner/one.git", true},
		{"http://SECRETUSER@github.com/owner/one.git", true},
		{"https://github.com/owner/one.git", false},
		{"git@github.com:owner/one.git", false},
		{"ssh://git@github.com/owner/one.git", false},
		{"https://github.com/owner/one.git?x=a@b", false},
	} {
		i, c := i, c
		// Subtests are numbered: a name taken from the URL would end up in the temp dir path.
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			root, mirror, head := fixture(t)
			gitIn(t, filepath.Join(mirror, "repos", "one"), "remote", "add", "origin", c.url)
			writeManifest(t, mirror, time.Now(), repoSpec{"owner/one", "repos/one", head})
			rep := observe(t, []string{root}, filepath.Join(root, "worker-test", "current"))
			a := rep.Repos[0]
			if a.RemoteURLHasUserinfo != c.want || a.Error != "" || !a.MatchesManifest {
				t.Fatalf("%s: %+v", c.url, a)
			}
			raw, _ := json.Marshal(rep)
			for _, banned := range []string{"SECRET", "github.com/owner", "x-access-token"} {
				if strings.Contains(string(raw), banned) {
					t.Fatalf("the remote URL leaked (%q): %s", banned, raw)
				}
			}
		})
	}
}

func TestMaxReposCapIsIncomplete(t *testing.T) {
	root, mirror, head := fixture(t)
	specs := make([]repoSpec, MaxRepos+1)
	for i := range specs {
		specs[i] = repoSpec{"owner/one", "repos/one", head}
	}
	writeManifest(t, mirror, time.Now(), specs...)
	rep := observe(t, []string{root}, filepath.Join(root, "worker-test", "current"))
	if len(rep.Repos) != MaxRepos || rep.Complete || !strings.Contains(rep.Mirror.Error, "only the first") {
		t.Fatalf("cap: %d repos, complete=%v, error=%q", len(rep.Repos), rep.Complete, rep.Mirror.Error)
	}
	for _, a := range rep.Repos {
		if a.Error != "" || !a.MatchesManifest {
			t.Fatalf("each inspected repo is fine: %+v", a)
		}
	}
}

func TestBannedConfigKeys(t *testing.T) {
	for key, want := range map[string]bool{
		"filter.lfs.clean": true, "filter.x.smudge": true, "include.path": true, "includeif.gitdir:/x.path": true,
		"core.fsmonitor": true, "core.hookspath": true, "core.sshcommand": true, "core.askpass": true, "core.worktree": true,
		"credential.helper": true, "credential.https://x.username": true, "url.https://x/.insteadof": true,
		"http.extraheader": true, "http.https://x/.extraheader": true, "remote.origin.pushinsteadof": true,
		"core.repositoryformatversion": false, "core.bare": false, "remote.origin.url": false,
		"remote.origin.fetch": false, "branch.main.remote": false, "core.filemode": false,
	} {
		if got := bannedConfigKey(key); got != want {
			t.Errorf("bannedConfigKey(%q) = %v, want %v", key, got, want)
		}
	}
}

// The Go module cache record is passed through as mirror.go (modcache, modules, complete, filled_at)
// and nothing else of it; a manifest without one reports no go record.
func TestGoModuleCacheRecordPassThrough(t *testing.T) {
	root, mirror, head := fixture(t)
	writeManifest(t, mirror, time.Now(), repoSpec{"o/one", "repos/one", head})
	if rep := observe(t, []string{root}, filepath.Join(root, "worker-test", "current")); rep.Mirror.Go != nil {
		t.Fatalf("no go record in the manifest, got %+v", rep.Mirror.Go)
	}
	b, err := os.ReadFile(filepath.Join(mirror, ManifestName))
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	m["go"] = map[string]any{"modcache": "/home/u/.local/share/ops/gomodcache", "modules": 24, "complete": true,
		"go": "/secret/path/to/go", "filled_at": "2026-12-19T04:07:16Z", "go_mods": []string{"o/one/ops"}}
	out, _ := json.Marshal(m)
	writeFile(t, filepath.Join(mirror, ManifestName), string(out))
	rep := observe(t, []string{root}, filepath.Join(root, "worker-test", "current"))
	g := rep.Mirror.Go
	if g == nil || g.Modcache != "/home/u/.local/share/ops/gomodcache" || g.Modules != 24 || !g.Complete || g.FilledAt != "2026-12-19T04:07:16Z" {
		t.Fatalf("go record not passed through: %+v", g)
	}
	js, _ := json.Marshal(rep)
	for _, leak := range []string{"/secret/path/to/go", "go_mods", "o/one/ops"} {
		if strings.Contains(string(js), leak) {
			t.Fatalf("response leaks %q: %s", leak, js)
		}
	}
	if !rep.Complete {
		t.Fatalf("a go record must not change completeness: %+v", rep)
	}
}
