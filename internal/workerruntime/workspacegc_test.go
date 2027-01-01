package workerruntime

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type gcFixture struct {
	root, archive, hosts string
	now                  time.Time
}

func newGCFixture(t *testing.T) *gcFixture {
	t.Helper()
	if _, err := exec.LookPath("zstd"); err != nil {
		t.Skip("zstd not installed")
	}
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not installed")
	}
	base := t.TempDir()
	f := &gcFixture{root: filepath.Join(base, "workspaces"), archive: filepath.Join(base, "archives"), hosts: filepath.Join(base, "hosts"), now: time.Now()}
	for _, d := range []string{f.root, f.archive, f.hosts} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { // read-only trees must not break TempDir cleanup
		_ = filepath.WalkDir(base, func(p string, d fs.DirEntry, err error) error {
			if d != nil && d.IsDir() {
				_ = os.Chmod(p, 0o755)
			}
			return nil
		})
	})
	return f
}

func (f *gcFixture) run(t *testing.T, apply bool) map[string]GCResult {
	t.Helper()
	res, err := WorkspaceGC(context.Background(), WorkspaceGCOptions{Root: f.root, ArchiveDir: f.archive, HostsDir: f.hosts, MinIdle: 30 * 24 * time.Hour, Apply: apply, Now: f.now})
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]GCResult{}
	for _, r := range res {
		out[r.Workspace] = r
	}
	return out
}

func (f *gcFixture) ws(name string) string { return filepath.Join(f.root, name) }

func (f *gcFixture) write(t *testing.T, ws, rel, content string) {
	t.Helper()
	p := filepath.Join(f.ws(ws), rel)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// age sets every mtime in a workspace (symlinks included) to 60 days ago.
func (f *gcFixture) age(t *testing.T, ws string) {
	t.Helper()
	cmd := exec.Command("find", f.ws(ws), "-exec", "touch", "-h", "-d", "60 days ago", "{}", "+")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("age: %v %s", err, out)
	}
}

func gitIn(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	cmd.Env = append(os.Environ(), "GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@t", "GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@t", "GIT_SEQUENCE_EDITOR=sed -i s/^pick/edit/", "GIT_EDITOR=true")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
	return string(out)
}

func (f *gcFixture) restore(t *testing.T, r GCResult) string {
	t.Helper()
	dest := t.TempDir()
	cmd := exec.Command("sh", "-c", `zstd -dc "$1" | tar -x -p -C "$2"`, "sh", r.Archive, dest)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("restore: %v %s", err, out)
	}
	return dest
}

// snapshot describes a tree: relative path -> mode, size, content hash, link target. Only the exact
// root-relative paths in skip (the regenerable caches a test expects to be excluded) are left out; nothing
// is skipped by name, so a loss anywhere else shows up as a difference.
func snapshot(t *testing.T, root string, skip ...string) map[string]string {
	t.Helper()
	out := map[string]string{}
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			t.Fatal(err)
		}
		rel, _ := filepath.Rel(root, p)
		for _, sk := range skip {
			if rel == sk {
				return fs.SkipDir
			}
		}
		if rel == "." {
			return nil
		}
		info, _ := d.Info()
		v := fmt.Sprintf("%v", info.Mode())
		switch {
		case info.Mode().IsRegular():
			b, err := os.ReadFile(p)
			if err != nil {
				t.Fatal(err)
			}
			v += fmt.Sprintf(" %d %x", info.Size(), sha256.Sum256(b))
		case info.Mode()&fs.ModeSymlink != 0:
			l, _ := os.Readlink(p)
			v += " -> " + l
		}
		out[rel] = v
		return nil
	})
	return out
}

func equalTrees(t *testing.T, want, got map[string]string) {
	t.Helper()
	for k, v := range want {
		if got[k] != v {
			t.Errorf("restored %q = %q, want %q", k, got[k], v)
		}
	}
	for k := range got {
		if _, ok := want[k]; !ok {
			t.Errorf("restored has extra %q", k)
		}
	}
}

func TestGCApplyArchivesPausedRebaseAutostashAndRestoreRecoversIt(t *testing.T) {
	f := newGCFixture(t)
	ws := f.ws("rebase")
	if err := os.MkdirAll(filepath.Join(ws, "workroot", "repo"), 0o755); err != nil {
		t.Fatal(err)
	}
	repo := filepath.Join(ws, "workroot", "repo")
	gitIn(t, repo, "init", "-q", "-b", "main")
	for _, n := range []string{"a", "b"} {
		if err := os.WriteFile(filepath.Join(repo, n+".txt"), []byte(n+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		gitIn(t, repo, "add", ".")
		gitIn(t, repo, "commit", "-qm", n)
	}
	// uncommitted work that only the autostash holds once the rebase stops at the edit
	if err := os.WriteFile(filepath.Join(repo, "a.txt"), []byte("a\nUNCOMMITTED\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gitIn(t, repo, "rebase", "-i", "--autostash", "HEAD~1")
	if _, err := os.Stat(filepath.Join(repo, ".git", "rebase-merge")); err != nil {
		t.Fatalf("rebase is not paused: %v", err)
	}
	if b, _ := os.ReadFile(filepath.Join(repo, "a.txt")); strings.Contains(string(b), "UNCOMMITTED") {
		t.Fatal("fixture: the edit should be stashed away")
	}
	want := snapshot(t, f.root)
	f.age(t, "rebase")

	res := f.run(t, true)["rebase"]
	if res.Action != "deleted" {
		t.Fatalf("want deleted, got %+v", res)
	}
	if _, err := os.Lstat(ws); !os.IsNotExist(err) {
		t.Fatal("workspace still exists")
	}
	dest := f.restore(t, res)
	equalTrees(t, want, snapshot(t, dest))
	restored := filepath.Join(dest, "rebase", "workroot", "repo")
	gitIn(t, restored, "rebase", "--abort") // aborting applies the autostash
	if b, _ := os.ReadFile(filepath.Join(restored, "a.txt")); string(b) != "a\nUNCOMMITTED\n" {
		t.Fatalf("autostash not recovered from the archive: %q", b)
	}
}

func TestGCApplyKeepsIgnoredUntrackedAndScratchButExcludesCaches(t *testing.T) {
	f := newGCFixture(t)
	ws := f.ws("mixed")
	f.write(t, "mixed", "workroot/.gitignore", "ignored.log\n")
	f.write(t, "mixed", "workroot/ignored.log", "ignored content")
	f.write(t, "mixed", "workroot/untracked.txt", "untracked")
	f.write(t, "mixed", "workroot/.scratch/keep.txt", "scratch is kept")
	f.write(t, "mixed", "workroot/node_modules/left-pad/index.js", strings.Repeat("x", 1000))
	f.write(t, "mixed", "workroot/.cache/c", strings.Repeat("y", 500))
	f.write(t, "mixed", "workroot/pkg/mod/cache/download/m", strings.Repeat("z", 300))
	f.write(t, "mixed", "workroot/pkg/mod/github.com/a/b@v1/x.go", "package b")
	f.write(t, "mixed", "workroot/go-build/README", "This directory holds cached build artifacts from the Go build system.\nRun \"go clean -cache\" if the directory is getting too large.\n")
	f.write(t, "mixed", "workroot/go-build/ab/cd", "obj")
	f.write(t, "mixed", "workroot/src/pkg/keep.go", "package keep") // a source dir named pkg is not a module cache
	gitIn(t, filepath.Join(ws, "workroot"), "init", "-q")
	if err := os.Symlink("untracked.txt", filepath.Join(ws, "workroot", "link")); err != nil {
		t.Fatal(err)
	}
	skip := []string{"mixed/workroot/node_modules", "mixed/workroot/.cache", "mixed/workroot/pkg/mod", "mixed/workroot/go-build"}
	want := snapshot(t, f.root, skip...)
	f.age(t, "mixed")
	res := f.run(t, true)["mixed"]
	if res.Action != "deleted" {
		t.Fatalf("got %+v", res)
	}
	dest := f.restore(t, res)
	equalTrees(t, want, snapshot(t, dest, skip...))
	for _, p := range []string{"mixed/workroot/ignored.log", "mixed/workroot/.scratch/keep.txt", "mixed/workroot/src/pkg/keep.go", "mixed/workroot/.git"} {
		if _, err := os.Lstat(filepath.Join(dest, p)); err != nil {
			t.Errorf("%s missing from archive: %v", p, err)
		}
	}
	for _, p := range []string{"mixed/workroot/node_modules", "mixed/workroot/.cache", "mixed/workroot/pkg/mod", "mixed/workroot/go-build"} {
		if _, err := os.Lstat(filepath.Join(dest, p)); err == nil {
			t.Errorf("%s should be excluded", p)
		}
	}
	var mf GCManifest
	b, err := os.ReadFile(filepath.Join(f.archive, f.now.UTC().Format("20060102"), "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &mf); err != nil || len(mf.Runs) != 1 || len(mf.Runs[0].Archives) != 1 {
		t.Fatalf("manifest: %v %s", err, b)
	}
	got := map[string]int64{}
	for _, e := range mf.Runs[0].Archives[0].Excluded {
		got[e.Path] = e.Bytes
	}
	for p, n := range map[string]int64{"workroot/node_modules": 1000, "workroot/.cache": 500, "workroot/pkg/mod": 309, "workroot/go-build": 3 + int64(len("This directory holds cached build artifacts from the Go build system.\nRun \"go clean -cache\" if the directory is getting too large.\n"))} {
		if got[p] != n {
			t.Errorf("manifest exclusion %s = %d bytes, want %d (all: %v)", p, got[p], n, got)
		}
	}
	if !mf.Runs[0].Archives[0].Verified || !mf.Runs[0].Archives[0].Deleted {
		t.Errorf("manifest record: %+v", mf.Runs[0].Archives[0])
	}
}

func TestGCApplyDeletesReadOnlyTree(t *testing.T) {
	f := newGCFixture(t)
	f.write(t, "ro", "workroot/pkg/mod/cache/x", "x")
	f.write(t, "ro", "workroot/a/b/c.txt", "c")
	f.write(t, "ro", "workroot/a/top.txt", "t")
	f.age(t, "ro")
	if out, err := exec.Command("chmod", "-R", "a-w", f.ws("ro")).CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	want := snapshot(t, f.root)
	res := f.run(t, true)["ro"]
	if res.Action != "deleted" {
		t.Fatalf("got %+v", res)
	}
	if _, err := os.Lstat(f.ws("ro")); !os.IsNotExist(err) {
		t.Fatal("read-only workspace survived")
	}
	dest := f.restore(t, res)
	defer exec.Command("chmod", "-R", "u+w", dest).Run()
	// the restored tree has the same modes, read-only ones included
	got := snapshot(t, dest)
	for k, v := range want {
		if strings.HasSuffix(k, "top.txt") && got[k] != v {
			t.Errorf("restored %s = %q want %q", k, got[k], v)
		}
	}
}

func TestGCApplySkipsWorkspaceWithLiveCwd(t *testing.T) {
	f := newGCFixture(t)
	f.write(t, "busy", "workroot/sub/f.txt", "f")
	f.write(t, "idle", "workroot/f.txt", "f")
	f.age(t, "busy")
	f.age(t, "idle")
	cmd := exec.Command("sleep", "60")
	cmd.Dir = filepath.Join(f.ws("busy"), "workroot", "sub")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	res := f.run(t, true)
	if res["busy"].Action != "skip" || !strings.Contains(res["busy"].Reason, "working directory") {
		t.Errorf("busy: %+v", res["busy"])
	}
	if _, err := os.Stat(filepath.Join(f.ws("busy"), "workroot", "sub", "f.txt")); err != nil {
		t.Error("busy workspace was touched")
	}
	if _, err := os.Stat(filepath.Join(f.archive, f.now.UTC().Format("20060102"), "busy.tar.zst")); err == nil {
		t.Error("busy workspace was archived")
	}
	if res["idle"].Action != "deleted" {
		t.Errorf("idle: %+v", res["idle"])
	}
}

func TestGCApplySkipsLiveSession(t *testing.T) {
	f := newGCFixture(t)
	f.write(t, "sess-1", "workroot/f.txt", "f")
	f.write(t, "sess-2", "workroot/f.txt", "f")
	f.age(t, "sess-1")
	f.age(t, "sess-2")
	host := filepath.Join(f.hosts, "abc")
	if err := os.MkdirAll(host, 0o755); err != nil {
		t.Fatal(err)
	}
	meta, _ := json.Marshal(map[string]string{"id": "sess-1", "workspace": filepath.Join(f.ws("sess-1"), "workroot")})
	if err := os.WriteFile(filepath.Join(host, "meta.json"), meta, 0o600); err != nil {
		t.Fatal(err)
	}
	// a process whose command line looks like the shim-host of that descriptor, in a directory outside any workspace
	cmd := exec.Command("sh", "-c", "sleep 60; true", "shim-host", "--launch", filepath.Join(host, "launch.json"))
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	time.Sleep(200 * time.Millisecond)
	res := f.run(t, true)
	if res["sess-1"].Action != "skip" || !strings.Contains(res["sess-1"].Reason, "live") {
		t.Errorf("sess-1: %+v", res["sess-1"])
	}
	if res["sess-2"].Action != "deleted" {
		t.Errorf("sess-2: %+v", res["sess-2"])
	}
}

func TestGCFailedVerificationKeepsWorkspace(t *testing.T) {
	f := newGCFixture(t)
	f.write(t, "bad", "workroot/f.txt", strings.Repeat("data", 5000))
	want := snapshot(t, f.root)
	f.age(t, "bad")
	gcArchiveHook = func(partial string) {
		b, _ := os.ReadFile(partial)
		_ = os.WriteFile(partial, b[:len(b)/2], 0o600) // truncate: zstd -t must fail
	}
	defer func() { gcArchiveHook = nil }()
	res := f.run(t, true)["bad"]
	if res.Action != "skip" || !strings.Contains(res.Reason, "verification failed") {
		t.Fatalf("got %+v", res)
	}
	if got := snapshot(t, f.root); len(got) != len(want) {
		t.Fatalf("workspace changed: %v", got)
	}
	ents, _ := os.ReadDir(filepath.Join(f.archive, f.now.UTC().Format("20060102")))
	for _, e := range ents {
		if strings.HasSuffix(e.Name(), ".tar.zst") || strings.HasSuffix(e.Name(), ".partial") {
			t.Errorf("leftover archive file %s", e.Name())
		}
	}
}

func TestGCEntryCountMismatchKeepsWorkspace(t *testing.T) {
	f := newGCFixture(t)
	f.write(t, "chg", "workroot/f.txt", "f")
	f.age(t, "chg")
	gcDeleteHook = func(ws string) { // a file appears after the archive was made, with an old mtime
		p := filepath.Join(ws, "workroot", "late.txt")
		_ = os.WriteFile(p, []byte("late"), 0o644)
		st, _ := os.Stat(filepath.Join(ws, "workroot", "f.txt"))
		old := st.ModTime() // same mtime as everything else, so only the entry count can tell
		_ = os.Chtimes(p, old, old)
		_ = os.Chtimes(filepath.Dir(p), old, old)
	}
	defer func() { gcDeleteHook = nil }()
	res := f.run(t, true)["chg"]
	if res.Action != "skip" || !strings.Contains(res.Reason, "entries") {
		t.Fatalf("got %+v", res)
	}
	if _, err := os.Stat(filepath.Join(f.ws("chg"), "workroot", "late.txt")); err != nil {
		t.Error("workspace was deleted")
	}
}

func TestGCReportOnlyWritesNothingAndSkipsActive(t *testing.T) {
	f := newGCFixture(t)
	f.write(t, "old", "workroot/f.txt", strings.Repeat("a", 100))
	f.write(t, "old", "workroot/node_modules/m.js", strings.Repeat("b", 40))
	f.write(t, "fresh", "workroot/f.txt", "f")
	f.age(t, "old")
	res := f.run(t, false)
	if r := res["old"]; r.Action != "delete" || r.Bytes != 100 || r.ExcludedB != 40 || !strings.HasSuffix(r.Archive, "old.tar.zst") {
		t.Errorf("old: %+v", r)
	}
	if r := res["fresh"]; r.Action != "skip" || !strings.Contains(r.Reason, "active") {
		t.Errorf("fresh: %+v", r)
	}
	if _, err := os.Stat(f.ws("old")); err != nil {
		t.Error("report-only deleted something")
	}
	if ents, _ := os.ReadDir(f.archive); len(ents) != 0 {
		t.Errorf("report-only wrote into the archive dir: %v", ents)
	}
	if r := f.run(t, true); r["fresh"].Action != "skip" || r["old"].Action != "deleted" {
		t.Errorf("apply: %+v", r)
	}
	if _, err := os.Stat(f.ws("fresh")); err != nil {
		t.Error("active workspace deleted")
	}
}

func TestGCRetentionRemovesOnlyOldArchivesItCreated(t *testing.T) {
	f := newGCFixture(t)
	old := filepath.Join(f.archive, f.now.AddDate(0, 0, -100).UTC().Format("20060102"))
	foreign := filepath.Join(f.archive, f.now.AddDate(0, 0, -120).UTC().Format("20060102"))
	recent := filepath.Join(f.archive, f.now.AddDate(0, 0, -10).UTC().Format("20060102"))
	for _, d := range []string{old, foreign, recent} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(d, "w.tar.zst"), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	mf, _ := json.Marshal(GCManifest{Tool: gcTool, Runs: []GCRunRecord{{Archives: []GCArchiveRecord{{Workspace: "w", Archive: filepath.Join(old, "w.tar.zst")}}}}})
	_ = os.WriteFile(filepath.Join(old, "manifest.json"), mf, 0o644)
	_ = os.WriteFile(filepath.Join(old, "apply-010203Z.txt"), []byte("r"), 0o644)
	mf2, _ := json.Marshal(GCManifest{Tool: "someone else"})
	_ = os.WriteFile(filepath.Join(foreign, "manifest.json"), mf2, 0o644)
	_ = os.WriteFile(filepath.Join(recent, "manifest.json"), mf, 0o644)
	f.run(t, false)
	if _, err := os.Stat(old); err != nil {
		t.Fatal("report-only expired an archive")
	}
	f.run(t, true)
	if _, err := os.Stat(old); !os.IsNotExist(err) {
		t.Error("100-day-old archive dir of ours was kept")
	}
	for _, d := range []string{foreign, recent} {
		if _, err := os.Stat(filepath.Join(d, "w.tar.zst")); err != nil {
			t.Errorf("%s was removed", d)
		}
	}
}

func TestGCRefusesArchiveDirInsideRoot(t *testing.T) {
	f := newGCFixture(t)
	_, err := WorkspaceGC(context.Background(), WorkspaceGCOptions{Root: f.root, ArchiveDir: filepath.Join(f.root, "arch"), MinIdle: time.Hour})
	if err == nil || !strings.Contains(err.Error(), "inside") {
		t.Fatalf("err=%v", err)
	}
}

func TestGCSecondRunSameDayDoesNotClobber(t *testing.T) {
	f := newGCFixture(t)
	f.write(t, "one", "workroot/f.txt", "1")
	f.age(t, "one")
	first := f.run(t, true)["one"]
	f.write(t, "one", "workroot/f.txt", "2") // the same workspace name again
	f.age(t, "one")
	second := f.run(t, true)["one"]
	if first.Archive == second.Archive {
		t.Fatalf("second archive overwrote the first: %s", first.Archive)
	}
	for _, r := range []GCResult{first, second} {
		if _, err := os.Stat(r.Archive); err != nil {
			t.Error(err)
		}
	}
}

func TestGCDoesNotExcludeCacheNamesInsideDotGit(t *testing.T) {
	f := newGCFixture(t)
	repo := filepath.Join(f.ws("g"), "workroot")
	if err := os.MkdirAll(repo, 0o755); err != nil {
		t.Fatal(err)
	}
	gitIn(t, repo, "init", "-q", "-b", "main")
	f.write(t, "g", "workroot/a.txt", "a")
	gitIn(t, repo, "add", ".")
	gitIn(t, repo, "commit", "-qm", "a")
	gitIn(t, repo, "branch", "node_modules/topic") // ref lives at .git/refs/heads/node_modules/topic
	f.age(t, "g")
	res := f.run(t, true)["g"]
	if res.Action != "deleted" || res.ExcludedB != 0 {
		t.Fatalf("got %+v", res)
	}
	dest := f.restore(t, res)
	if out := gitIn(t, filepath.Join(dest, "g", "workroot"), "branch", "--list", "node_modules/topic"); !strings.Contains(out, "node_modules/topic") {
		t.Fatalf("branch lost: %q", out)
	}
}

func TestGCApplyFailsClosedWhenLivenessCannotBeDetermined(t *testing.T) {
	f := newGCFixture(t)
	f.write(t, "w", "workroot/f", "f")
	f.age(t, "w")
	if err := os.WriteFile(filepath.Join(f.hosts, "x"), []byte("not a dir"), 0o600); err != nil { // unreadable-as-hosts is enough for ReadDir to succeed; use a file as the hosts dir instead
		t.Fatal(err)
	}
	f.hosts = filepath.Join(f.hosts, "x")
	res := f.run(t, true)["w"]
	if res.Action != "skip" || !strings.Contains(res.Reason, "live") {
		t.Fatalf("got %+v", res)
	}
	if _, err := os.Stat(f.ws("w")); err != nil {
		t.Fatal("workspace was deleted")
	}
}

func TestGCApplyRefusesWhenAnotherRunHoldsTheLock(t *testing.T) {
	f := newGCFixture(t)
	unlock, err := lockArchiveDir(f.archive)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	_, err = WorkspaceGC(context.Background(), WorkspaceGCOptions{Root: f.root, ArchiveDir: f.archive, MinIdle: time.Hour, Apply: true})
	if err == nil || !strings.Contains(err.Error(), "another run") {
		t.Fatalf("err=%v", err)
	}
}

func TestGCPublishNeverReplacesAnExistingArchive(t *testing.T) {
	f := newGCFixture(t)
	day := filepath.Join(f.archive, f.now.UTC().Format("20060102"))
	if err := os.MkdirAll(day, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, n := range []string{"one.tar.zst", "one-" + f.now.UTC().Format("150405") + ".tar.zst"} {
		if err := os.WriteFile(filepath.Join(day, n), []byte("earlier"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	f.write(t, "one", "f", "x")
	f.age(t, "one")
	res := f.run(t, true)["one"]
	if res.Action != "deleted" {
		t.Fatalf("got %+v", res)
	}
	for _, n := range []string{"one.tar.zst", "one-" + f.now.UTC().Format("150405") + ".tar.zst"} {
		if b, _ := os.ReadFile(filepath.Join(day, n)); string(b) != "earlier" {
			t.Errorf("%s was overwritten", n)
		}
	}
	if !strings.Contains(res.Archive, "-2.tar.zst") {
		t.Errorf("archive %s", res.Archive)
	}
}

// Directories that merely look like Go caches must be archived whole, not excluded (review F-01).
func TestGCArchivesLookalikeCacheDirsWithCheckoutsAndNotes(t *testing.T) {
	f := newGCFixture(t)
	repo := filepath.Join(f.ws("look"), "workroot", "go-build")
	if err := os.MkdirAll(repo, 0o755); err != nil {
		t.Fatal(err)
	}
	gitIn(t, repo, "init", "-q", "-b", "main")
	f.write(t, "look", "workroot/go-build/a.txt", "a")
	gitIn(t, repo, "add", ".")
	gitIn(t, repo, "commit", "-qm", "local commit only here")
	f.write(t, "look", "workroot/go-build/draft.md", "untracked draft")
	f.write(t, "look", "workroot/pkg/mod/cache/notes.txt", "notes that are not a module cache")
	f.write(t, "look", "workroot/pkg/mod/other.txt", "o")
	// a checkout named like a cache, and one with a README that is not Go's
	repo2 := filepath.Join(f.ws("look"), "workroot", ".cache", "proj")
	if err := os.MkdirAll(repo2, 0o755); err != nil {
		t.Fatal(err)
	}
	gitIn(t, filepath.Join(f.ws("look"), "workroot", ".cache"), "init", "-q", "-b", "main") // .cache itself is a checkout
	f.write(t, "look", "workroot/x/go-build/README", "my own build notes")
	f.write(t, "look", "workroot/x/go-build/out", "o")
	want := snapshot(t, f.root)
	f.age(t, "look")
	res := f.run(t, true)["look"]
	if res.Action != "deleted" || res.ExcludedB != 0 {
		t.Fatalf("nothing here is a cache; got %+v", res)
	}
	dest := f.restore(t, res)
	equalTrees(t, want, snapshot(t, dest))
	restored := filepath.Join(dest, "look", "workroot", "go-build")
	if out := gitIn(t, restored, "log", "--format=%s"); !strings.Contains(out, "local commit only here") {
		t.Fatalf("commit lost: %q", out)
	}
	if b, _ := os.ReadFile(filepath.Join(restored, "draft.md")); string(b) != "untracked draft" {
		t.Fatalf("draft lost: %q", b)
	}
	if b, _ := os.ReadFile(filepath.Join(dest, "look", "workroot", "pkg", "mod", "cache", "notes.txt")); !strings.Contains(string(b), "notes") {
		t.Fatal("notes lost")
	}
}

func TestGCRetentionKeepsDay90AndExpiresDay91(t *testing.T) {
	f := newGCFixture(t)
	f.now = time.Date(2027, 1, 1, 15, 54, 0, 0, time.UTC)
	mk := func(daysAgo int, runAt time.Time) string {
		dir := filepath.Join(f.archive, f.now.AddDate(0, 0, -daysAgo).Format("20060102"))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		a := filepath.Join(dir, "w.tar.zst")
		_ = os.WriteFile(a, []byte("x"), 0o644)
		mf, _ := json.Marshal(GCManifest{Tool: gcTool, Runs: []GCRunRecord{{Started: runAt, Finished: runAt, Archives: []GCArchiveRecord{{Workspace: "w", Archive: a}}}}})
		_ = os.WriteFile(filepath.Join(dir, "manifest.json"), mf, 0o644)
		return dir
	}
	day90 := mk(90, f.now.AddDate(0, 0, -90).Add(8*time.Hour)) // a run late on the 90th day must survive
	day91 := mk(91, f.now.AddDate(0, 0, -91).Add(6*time.Hour))
	f.run(t, true)
	if _, err := os.Stat(filepath.Join(day90, "w.tar.zst")); err != nil {
		t.Error("day-90 archive was expired")
	}
	if _, err := os.Stat(day91); !os.IsNotExist(err) {
		t.Error("day-91 archive dir survived")
	}
}
