package workerruntime

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

func git(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	cmd.Env = append(os.Environ(), "GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@t", "GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@t")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
}

// fixtureCheckout makes a checkout with one commit and the given origin, backed up to backup (when non-empty).
func fixtureCheckout(t *testing.T, dir, origin, backup string, age time.Duration) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	git(t, dir, "init", "-q")
	git(t, dir, "remote", "add", "origin", origin)
	f := filepath.Join(dir, "a.txt")
	if err := os.WriteFile(f, []byte(dir), 0o644); err != nil {
		t.Fatal(err)
	}
	git(t, dir, "add", ".")
	git(t, dir, "commit", "-qm", "c")
	if backup != "" {
		git(t, dir, "push", "-q", "-f", backup, "HEAD:refs/heads/b-"+strings.ReplaceAll(strings.Trim(dir, "/"), "/", "_"))
	}
	old := time.Now().Add(-age)
	if err := os.Chtimes(f, old, old); err != nil {
		t.Fatal(err)
	}
}

func bareRepo(t *testing.T) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "backup.git")
	cmd := exec.Command("git", "init", "-q", "--bare", p)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	return p
}

func gcRun(t *testing.T, root, backup string, apply bool) map[string]GCResult {
	t.Helper()
	// "ro/*": the read-only cache tree in the fixture is git-ignored and named explicitly
	res, err := WorkspaceGC(context.Background(), WorkspaceGCOptions{Root: root, Gone: []GoneRepo{{Slug: "hollis-labs/loom", Backup: backup}}, MinIdle: 30 * 24 * time.Hour, Apply: apply, AllowUntracked: []string{"ro/*"}})
	if err != nil {
		t.Fatal(err)
	}
	m := map[string]GCResult{}
	for _, r := range res {
		m[r.Path] = r
	}
	return m
}

func exists(p string) bool { _, err := os.Lstat(p); return err == nil }

func TestWorkspaceGC(t *testing.T) {
	root := t.TempDir()
	backup := bareRepo(t)
	old := 60 * 24 * time.Hour
	ws := filepath.Join(root, "ws1")

	gone := filepath.Join(ws, "workroot", "loom")
	fixtureCheckout(t, gone, "git@github.com:hollis-labs/loom.git", backup, old)
	// read-only tree, like a Go module cache
	ro := filepath.Join(gone, "ro")
	_ = os.MkdirAll(ro, 0o755)
	_ = os.WriteFile(filepath.Join(ro, "f"), []byte("x"), 0o444)
	_ = os.Chtimes(filepath.Join(ro, "f"), time.Now().Add(-old), time.Now().Add(-old))
	_ = os.Chmod(ro, 0o555)
	t.Cleanup(func() { _ = os.Chmod(ro, 0o755) })
	git(t, gone, "config", "core.excludesfile", "/dev/null")
	_ = os.WriteFile(filepath.Join(gone, ".git", "info", "exclude"), []byte("ro/\n"), 0o644)

	other := filepath.Join(ws, "workroot", "tools") // same old path reused by a different, live repo
	fixtureCheckout(t, other, "git@github.com:hollis-labs/tools.git", "", old)
	young := filepath.Join(root, "ws2", "loom")
	fixtureCheckout(t, young, "https://github.com/hollis-labs/loom", backup, time.Hour)
	unbacked := filepath.Join(root, "ws3", "loom")
	fixtureCheckout(t, unbacked, "git@github.com:hollis-labs/loom.git", "", old)
	dirty := filepath.Join(root, "ws4", "loom")
	fixtureCheckout(t, dirty, "git@github.com:hollis-labs/loom.git", backup, old)
	_ = os.WriteFile(filepath.Join(dirty, "wip.txt"), []byte("work"), 0o644)
	_ = os.Chtimes(filepath.Join(dirty, "wip.txt"), time.Now().Add(-old), time.Now().Add(-old))
	plain := filepath.Join(root, "ws5", "workroot", "notes") // not a checkout
	_ = os.MkdirAll(plain, 0o755)
	_ = os.WriteFile(filepath.Join(plain, "n.txt"), []byte("keep"), 0o644)
	// a gone checkout that holds an unrelated live checkout
	parent := filepath.Join(root, "ws6", "loom")
	fixtureCheckout(t, parent, "git@github.com:hollis-labs/loom.git", backup, old)
	child := filepath.Join(parent, "nested-tools")
	fixtureCheckout(t, child, "git@github.com:hollis-labs/tools.git", "", old)
	_ = os.WriteFile(filepath.Join(parent, ".git", "info", "exclude"), []byte("nested-tools/\n"), 0o644)

	// dry run changes nothing and reports the right decisions
	dry := gcRun(t, root, backup, false)
	for p, want := range map[string]string{gone: "delete", young: "skip", unbacked: "skip", dirty: "skip", parent: "skip"} {
		if dry[p].Action != want {
			t.Errorf("dry %s: action %q (%s), want %q", p, dry[p].Action, dry[p].Reason, want)
		}
	}
	for _, p := range []string{other, plain, child} {
		if _, ok := dry[p]; ok {
			t.Errorf("%s is not a gone repo and must not be reported", p)
		}
	}
	if !exists(gone) {
		t.Fatal("dry run deleted")
	}

	gcRun(t, root, backup, true)
	if exists(gone) {
		t.Error("eligible checkout not removed")
	}
	if !exists(filepath.Join(ws, "workroot")) {
		t.Error("workroot directory must remain")
	}
	for _, p := range []string{other, young, unbacked, dirty, plain, parent, child} {
		if !exists(p) {
			t.Errorf("%s must be preserved", p)
		}
	}

	// replay is a no-op and reports nothing deletable; unrelated content survives
	again := gcRun(t, root, backup, true)
	for p, r := range again {
		if r.Action == "delete" || r.Action == "deleted" {
			t.Errorf("replay selected %s", p)
		}
	}
	if !exists(other) || !exists(plain) {
		t.Error("replay removed unrelated content")
	}

	// reusing a workroot path for a different repo is never selected
	fixtureCheckout(t, filepath.Join(ws, "workroot", "loom"), "git@github.com:hollis-labs/loom-next.git", backup, old)
	if r := gcRun(t, root, backup, true); r[filepath.Join(ws, "workroot", "loom")].Action != "" {
		t.Error("checkout with a different current origin was considered")
	}
	if !exists(filepath.Join(ws, "workroot", "loom")) {
		t.Error("different-origin checkout removed")
	}
}

func TestOriginSlug(t *testing.T) {
	for in, want := range map[string]string{
		"git@github.com:hollis-labs/loom.git":  "hollis-labs/loom",
		"https://github.com/hollis-labs/loom":  "hollis-labs/loom",
		"https://github.com/hollis-labs/loom/": "hollis-labs/loom",
		"/home/u/dev/projects/agent-setup":     "projects/agent-setup",
		"":                                     "",
	} {
		if got := originSlug(in); got != want {
			t.Errorf("originSlug(%q)=%q want %q", in, got, want)
		}
	}
}

func keys(m map[string]GCResult, action string) []string {
	var out []string
	for p, r := range m {
		if r.Action == action || (action == "delete" && r.Action == "deleted") {
			out = append(out, p)
		}
	}
	sort.Strings(out)
	return out
}

func runGC(t *testing.T, root, backup string, apply bool, allow ...string) map[string]GCResult {
	t.Helper()
	res, err := WorkspaceGC(context.Background(), WorkspaceGCOptions{Root: root, Gone: []GoneRepo{{Slug: "hollis-labs/loom", Backup: backup}}, MinIdle: 30 * 24 * time.Hour, Apply: apply, AllowUntracked: allow})
	if err != nil {
		t.Fatal(err)
	}
	m := map[string]GCResult{}
	for _, r := range res {
		m[r.Path] = r
	}
	return m
}

const goneOrigin = "git@github.com:hollis-labs/loom.git"

// B1: a linked sibling worktree holds the only copy of a commit in the shared database.
func TestWorkspaceGCKeepsLinkedWorktreeGroups(t *testing.T) {
	root, backup := t.TempDir(), bareRepo(t)
	main := filepath.Join(root, "ws", "workroot")
	fixtureCheckout(t, main, goneOrigin, backup, 50*24*time.Hour)
	wt := filepath.Join(root, "ws", "wt")
	git(t, main, "worktree", "add", "-q", "--detach", wt)
	if err := os.WriteFile(filepath.Join(wt, "new.txt"), []byte("only copy"), 0o644); err != nil {
		t.Fatal(err)
	}
	git(t, wt, "add", ".")
	git(t, wt, "commit", "-qm", "only here")
	for _, apply := range []bool{false, true} {
		got := runGC(t, root, backup, apply)
		if r := got[main]; r.Action != "skip" || !strings.Contains(r.Reason, "worktrees registered") {
			t.Fatalf("apply=%v main: %+v", apply, r)
		}
	}
	if out, err := exec.Command("git", "-C", wt, "log", "-1", "--format=%s").Output(); err != nil || strings.TrimSpace(string(out)) != "only here" {
		t.Fatalf("sibling commit unreadable: %v %q", err, out)
	}
	// a linked checkout itself is never selected either
	if got := runGC(t, root, backup, true); got[wt].Action == "deleted" || got[wt].Action == "delete" || !exists(wt) {
		t.Fatalf("linked worktree selected: %+v", got[wt])
	}
}

// B2: preview and apply approve the same set; an eligible nested clone does not change the outer decision between modes.
func TestWorkspaceGCPreviewEqualsApplyForNestedCheckouts(t *testing.T) {
	root, backup := t.TempDir(), bareRepo(t)
	old := 60 * 24 * time.Hour
	outer := filepath.Join(root, "ws", "workroot")
	fixtureCheckout(t, outer, goneOrigin, backup, old)
	inner := filepath.Join(outer, "inner")
	fixtureCheckout(t, inner, goneOrigin, backup, old)
	outerOnly := filepath.Join(root, "ws2", "workroot")
	fixtureCheckout(t, outerOnly, goneOrigin, backup, old)
	live := filepath.Join(outerOnly, "live") // unbacked nested checkout => outer must stay
	fixtureCheckout(t, live, goneOrigin, "", old)

	prev := keys(runGC(t, root, backup, false), "delete")
	applied := keys(runGC(t, root, backup, true), "delete")
	if strings.Join(prev, ",") != strings.Join(applied, ",") {
		t.Fatalf("preview %v != apply %v", prev, applied)
	}
	want := []string{inner, outer}
	sort.Strings(want)
	if strings.Join(prev, ",") != strings.Join(want, ",") {
		t.Fatalf("plan %v want %v", prev, want)
	}
	if exists(inner) || !exists(outerOnly) || !exists(live) {
		t.Fatalf("apply result wrong: inner=%v outerOnly=%v live=%v", exists(inner), exists(outerOnly), exists(live))
	}
	if n := len(keys(runGC(t, root, backup, true), "delete")); n != 0 {
		t.Fatalf("replay selected %d", n)
	}
}

// B3: every stash entry must be in the backup, and the backup must not borrow objects from the source.
func TestWorkspaceGCBackupMustHoldStashesAndBeIndependent(t *testing.T) {
	root, backup := t.TempDir(), bareRepo(t)
	c := filepath.Join(root, "ws", "workroot")
	fixtureCheckout(t, c, goneOrigin, backup, 50*24*time.Hour)
	old := time.Now().Add(-50 * 24 * time.Hour)
	for _, n := range []string{"one", "two"} {
		f := filepath.Join(c, "a.txt")
		if err := os.WriteFile(f, []byte(n), 0o644); err != nil {
			t.Fatal(err)
		}
		git(t, c, "stash", "push", "-q")
	}
	_ = os.Chtimes(filepath.Join(c, "a.txt"), old, old)
	git(t, c, "push", "-q", "-f", backup, "refs/stash:refs/backup/stash-tip") // tip only; the older entry is not in the backup
	if r := runGC(t, root, backup, true)[c]; r.Action != "skip" || !strings.Contains(r.Reason, "not in backup") {
		t.Fatalf("older stash not caught: %+v", r)
	}
	if !exists(c) {
		t.Fatal("checkout removed with an unbacked stash")
	}
	// back up every stash entry: now eligible
	for i, sha := range strings.Fields(string(mustOut(t, c, "stash", "list", "--format=%H"))) {
		git(t, c, "push", "-q", backup, sha+":refs/backup/stash"+strconv.Itoa(i))
	}
	if r := runGC(t, root, backup, false)[c]; r.Action != "delete" {
		t.Fatalf("fully backed-up stashes rejected: %+v", r)
	}

	// a --shared bare clone depends on the source's objects
	shared := filepath.Join(t.TempDir(), "shared.git")
	if out, err := exec.Command("git", "clone", "-q", "--bare", "--shared", c, shared).CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	if r := runGC(t, root, shared, true)[c]; r.Action != "skip" || !strings.Contains(r.Reason, "borrows objects") {
		t.Fatalf("shared backup accepted: %+v", r)
	}
	// a backup inside the checkout is rejected
	inside := filepath.Join(c, "backup.git")
	if out, err := exec.Command("git", "init", "-q", "--bare", inside).CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	if r := runGC(t, root, inside, true)[c]; r.Action != "skip" {
		t.Fatalf("in-tree backup accepted: %+v", r)
	}
	if !exists(c) {
		t.Fatal("checkout removed")
	}
}

func mustOut(t *testing.T, dir string, args ...string) []byte {
	t.Helper()
	out, err := exec.Command("git", append([]string{"-C", dir}, args...)...).Output()
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// B4: locally authored untracked files are never disposable; only operator-allowed patterns are.
func TestWorkspaceGCKeepsLocalUntrackedFiles(t *testing.T) {
	root, backup := t.TempDir(), bareRepo(t)
	old := time.Now().Add(-50 * 24 * time.Hour)
	c := filepath.Join(root, "ws", "workroot")
	fixtureCheckout(t, c, goneOrigin, backup, 50*24*time.Hour)
	put := func(rel string) {
		p := filepath.Join(c, rel)
		_ = os.MkdirAll(filepath.Dir(p), 0o755)
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		_ = os.Chtimes(p, old, old)
	}
	put(".mcp.json")
	put(".agents/skills/local/SKILL.md")
	r := runGC(t, root, backup, true)[c]
	if r.Action != "skip" || !strings.Contains(r.Reason, ".agents/skills/local/SKILL.md") {
		t.Fatalf("local skill not protected: %+v", r)
	}
	if !exists(filepath.Join(c, ".agents/skills/local/SKILL.md")) {
		t.Fatal("local file deleted")
	}
	// planted-only tree is removable once the operator names the patterns; nothing is built in
	os.RemoveAll(filepath.Join(c, ".agents"))
	put(".claude/settings.json")
	if r := runGC(t, root, backup, false, ".claude/*")[c]; r.Action != "skip" || !strings.Contains(r.Reason, ".mcp.json") {
		t.Fatalf("unallowed .mcp.json accepted: %+v", r)
	}
	if r := runGC(t, root, backup, false, ".mcp.json")[c]; r.Action != "skip" || !strings.Contains(r.Reason, ".claude/settings.json") {
		t.Fatalf("unallowed .claude accepted: %+v", r)
	}
	if !exists(filepath.Join(c, ".mcp.json")) || !exists(filepath.Join(c, ".claude/settings.json")) {
		t.Fatal("file deleted while blocked")
	}
	if r := runGC(t, root, backup, true, ".claude/*", ".mcp.json")[c]; r.Action != "deleted" {
		t.Fatalf("allowed planted files blocked: %+v", r)
	}
}

func writeOld(t *testing.T, p, body string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-50 * 24 * time.Hour)
	if err := os.Chtimes(p, old, old); err != nil {
		t.Fatal(err)
	}
}

// F-01: git-ignored files are invisible to `git status` but are still the only copy of local work.
func TestWorkspaceGCKeepsIgnoredFilesUnlessAllowed(t *testing.T) {
	root, backup := t.TempDir(), bareRepo(t)
	c := filepath.Join(root, "ws", "workroot")
	fixtureCheckout(t, c, goneOrigin, backup, 50*24*time.Hour)
	if err := os.WriteFile(filepath.Join(c, ".git", "info", "exclude"), []byte(".scratch/\nnode_modules/\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	ev := filepath.Join(c, ".scratch", "test-results", "error-context.md")
	writeOld(t, ev, "evidence")
	writeOld(t, filepath.Join(c, "node_modules", "x", "index.js"), "cache")
	if out := mustOut(t, c, "status", "--porcelain"); len(out) != 0 {
		t.Fatalf("fixture must look clean to git status, got %q", out)
	}
	for _, apply := range []bool{false, true} {
		r := runGC(t, root, backup, apply, "node_modules/*")[c]
		if r.Action != "skip" || !strings.Contains(r.Reason, ".scratch/test-results/error-context.md") {
			t.Fatalf("apply=%v ignored evidence not protected: %+v", apply, r)
		}
	}
	if !exists(ev) || !exists(c) {
		t.Fatal("ignored file deleted")
	}
	// a pattern for the evidence tree but not the cache still blocks, naming the cache
	if r := runGC(t, root, backup, true, ".scratch/*")[c]; r.Action != "skip" || !strings.Contains(r.Reason, "node_modules") {
		t.Fatalf("unallowed cache accepted: %+v", r)
	}
	if !exists(ev) {
		t.Fatal("ignored file deleted")
	}
	// both named by the operator: removable
	if r := runGC(t, root, backup, true, ".scratch/*", "**/node_modules/*")[c]; r.Action != "deleted" {
		t.Fatalf("allowed ignored files blocked: %+v", r)
	}
	if exists(filepath.Join(c, "a.txt")) || exists(ev) {
		t.Fatal("not removed")
	}
}

// F-01: a .mcp.json in a nested clone is not known to be engine-planted and is never exempt.
func TestWorkspaceGCMcpJSONNotExemptInNestedClone(t *testing.T) {
	root, backup := t.TempDir(), bareRepo(t)
	outer := filepath.Join(root, "ws", "workroot")
	fixtureCheckout(t, outer, goneOrigin, backup, 50*24*time.Hour)
	inner := filepath.Join(outer, "sub", "clone")
	fixtureCheckout(t, inner, goneOrigin, backup, 50*24*time.Hour)
	mcp := filepath.Join(inner, ".mcp.json")
	writeOld(t, mcp, `{"local":"config"}`)
	for _, apply := range []bool{false, true} {
		got := runGC(t, root, backup, apply)
		if r := got[inner]; r.Action != "skip" || !strings.Contains(r.Reason, ".mcp.json") {
			t.Fatalf("apply=%v nested .mcp.json not protected: %+v", apply, r)
		}
		if r := got[outer]; r.Action != "skip" {
			t.Fatalf("apply=%v outer must stay while the inner clone stays: %+v", apply, r)
		}
	}
	if !exists(mcp) {
		t.Fatal("nested .mcp.json deleted")
	}
	// the operator may explicitly allow it
	if r := runGC(t, root, backup, true, ".mcp.json")[inner]; r.Action != "deleted" {
		t.Fatalf("explicit allow ignored: %+v", r)
	}
}

// F-02: a blobless/partial backup holds the tip commit but not the file contents.
func TestWorkspaceGCRejectsPartialBackup(t *testing.T) {
	root := t.TempDir()
	c := filepath.Join(root, "ws", "workroot")
	fixtureCheckout(t, c, goneOrigin, "", 50*24*time.Hour)
	git(t, c, "config", "uploadpack.allowFilter", "true")
	partial := filepath.Join(t.TempDir(), "partial.git")
	if out, err := exec.Command("git", "clone", "-q", "--bare", "--filter=blob:none", "file://"+c, partial).CombinedOutput(); err != nil {
		t.Fatalf("partial clone: %v %s", err, out)
	}
	if out := mustOut(t, partial, "rev-list", "--objects", "--all", "--missing=print"); !strings.Contains(string(out), "?") {
		t.Fatalf("fixture is not actually partial: %q", out)
	}
	for _, apply := range []bool{false, true} {
		r := runGC(t, root, partial, apply)[c]
		if r.Action != "skip" || !strings.Contains(r.Reason, "backup unusable") || !strings.Contains(r.Reason, "partial") {
			t.Fatalf("apply=%v partial backup accepted: %+v", apply, r)
		}
	}
	if !exists(c) || !exists(filepath.Join(c, "a.txt")) {
		t.Fatal("source deleted against a partial backup")
	}
}

// F-02: even without promisor markers, a backup that lacks a reachable object is not a backup.
func TestWorkspaceGCRejectsBackupMissingReachableObjects(t *testing.T) {
	root := t.TempDir()
	c := filepath.Join(root, "ws", "workroot")
	fixtureCheckout(t, c, goneOrigin, "", 50*24*time.Hour)
	full := bareRepo(t)
	git(t, c, "push", "-q", full, "HEAD:refs/heads/main")
	// remove the file's blob from the backup's object store, leaving the commit and tree
	blob := strings.TrimSpace(string(mustOut(t, c, "rev-parse", "HEAD:a.txt")))
	if err := os.Remove(filepath.Join(full, "objects", blob[:2], blob[2:])); err != nil {
		t.Skipf("blob not stored loose: %v", err)
	}
	for _, apply := range []bool{false, true} {
		r := runGC(t, root, full, apply)[c]
		if r.Action != "skip" || !strings.Contains(r.Reason, "not in backup") || !strings.Contains(r.Reason, blob) {
			t.Fatalf("apply=%v incomplete backup accepted: %+v", apply, r)
		}
	}
	if !exists(c) {
		t.Fatal("source deleted against an incomplete backup")
	}
}

// F-03: a relative backup path must be made absolute before the containment check.
func TestWorkspaceGCRelativeBackupPathInsideCheckout(t *testing.T) {
	root := t.TempDir()
	c := filepath.Join(root, "ws", "workroot")
	fixtureCheckout(t, c, goneOrigin, "", 50*24*time.Hour)
	// a populated bare backup hidden from git status inside .git
	save := filepath.Join(c, ".git", "save.git")
	if out, err := exec.Command("git", "init", "-q", "--bare", save).CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	git(t, c, "push", "-q", save, "HEAD:refs/heads/main")
	if out := mustOut(t, c, "status", "--porcelain"); len(out) != 0 {
		t.Fatalf("backup must be invisible to git status, got %q", out)
	}
	abs := runGC(t, root, save, false)[c]
	if abs.Action != "skip" || !strings.Contains(abs.Reason, "inside the checkout") {
		t.Fatalf("absolute in-tree backup: %+v", abs)
	}
	t.Chdir(filepath.Join(root, "ws"))
	for _, apply := range []bool{false, true} {
		r := runGC(t, root, filepath.Join("workroot", ".git", "save.git"), apply)[c]
		if r.Action != "skip" || !strings.Contains(r.Reason, "inside the checkout") {
			t.Fatalf("apply=%v relative in-tree backup: %+v", apply, r)
		}
	}
	if !exists(c) || !exists(save) {
		t.Fatal("checkout or backup deleted")
	}
}

// A relative path to a genuinely external backup still works.
func TestWorkspaceGCRelativeExternalBackupAccepted(t *testing.T) {
	root, backup := t.TempDir(), bareRepo(t)
	c := filepath.Join(root, "ws", "workroot")
	fixtureCheckout(t, c, goneOrigin, backup, 50*24*time.Hour)
	t.Chdir(filepath.Dir(backup))
	if r := runGC(t, root, filepath.Base(backup), true)[c]; r.Action != "deleted" {
		t.Fatalf("relative external backup rejected: %+v", r)
	}
}

// R1-F01: an embedded clone beyond the discovery depth (or inside node_modules) holds refs the backup lacks;
// file allowlists must not waive it.
func TestWorkspaceGCKeepsUndiscoveredEmbeddedClones(t *testing.T) {
	for _, rel := range []string{".scratch/a/b/c/d/e/f/inner", "node_modules/pkg/inner"} {
		t.Run(rel, func(t *testing.T) {
			root, backup := t.TempDir(), bareRepo(t)
			c := filepath.Join(root, "ws", "workroot")
			fixtureCheckout(t, c, goneOrigin, backup, 50*24*time.Hour)
			inner := filepath.Join(c, filepath.FromSlash(rel))
			fixtureCheckout(t, inner, "git@github.com:hollis-labs/tools.git", "", 50*24*time.Hour)
			only := strings.TrimSpace(string(mustOut(t, inner, "rev-parse", "HEAD")))
			for _, apply := range []bool{false, true} {
				r := runGC(t, root, backup, apply, ".scratch/*", "**/node_modules/*")[c]
				if r.Action != "skip" || !strings.Contains(r.Reason, "embedded repository") {
					t.Fatalf("apply=%v embedded clone not protected: %+v", apply, r)
				}
			}
			if got := strings.TrimSpace(string(mustOut(t, inner, "rev-parse", "HEAD"))); got != only || !exists(filepath.Join(inner, "a.txt")) {
				t.Fatal("embedded clone damaged")
			}
		})
	}
}

// R1-F02: a deinitialised submodule keeps its refs under .git/modules.
func TestWorkspaceGCKeepsRetainedSubmoduleRepos(t *testing.T) {
	t.Setenv("GIT_CONFIG_COUNT", "1")
	t.Setenv("GIT_CONFIG_KEY_0", "protocol.file.allow")
	t.Setenv("GIT_CONFIG_VALUE_0", "always")
	root, backup := t.TempDir(), bareRepo(t)
	subsrc := filepath.Join(t.TempDir(), "subsrc")
	fixtureCheckout(t, subsrc, "git@github.com:hollis-labs/tools.git", "", time.Hour)
	c := filepath.Join(root, "ws", "workroot")
	fixtureCheckout(t, c, goneOrigin, "", 50*24*time.Hour)
	git(t, c, "submodule", "add", "-q", "file://"+subsrc, "sub")
	git(t, c, "commit", "-qm", "add sub")
	git(t, c, "push", "-q", backup, "HEAD:refs/heads/main")
	old := time.Now().Add(-50 * 24 * time.Hour)
	_ = os.Chtimes(filepath.Join(c, ".gitmodules"), old, old)
	sub := filepath.Join(c, "sub")
	branch := strings.TrimSpace(string(mustOut(t, sub, "symbolic-ref", "--short", "HEAD")))
	if branch == "" {
		t.Fatal("submodule must be on a branch")
	}
	writeOld(t, filepath.Join(sub, "only.txt"), "only copy")
	git(t, sub, "add", ".")
	git(t, sub, "commit", "-qm", "only in submodule")
	tip := strings.TrimSpace(string(mustOut(t, sub, "rev-parse", "HEAD")))
	git(t, sub, "checkout", "-q", "--detach", "HEAD~1")
	git(t, c, "submodule", "deinit", "-q", "sub")
	if out := mustOut(t, c, "status", "--porcelain"); len(out) != 0 {
		t.Fatalf("parent must look clean, got %q", out)
	}
	for _, apply := range []bool{false, true} {
		r := runGC(t, root, backup, apply)[c]
		if r.Action != "skip" || !strings.Contains(r.Reason, ".git/modules") {
			t.Fatalf("apply=%v retained submodule repo not protected: %+v", apply, r)
		}
	}
	if got := strings.TrimSpace(string(mustOut(t, filepath.Join(c, ".git", "modules", "sub"), "rev-parse", "refs/heads/"+branch))); got != tip {
		t.Fatalf("submodule branch lost: %s", got)
	}
}

// R1-F03: skip-worktree / assume-unchanged edits are invisible to git status.
func TestWorkspaceGCKeepsSkipWorktreeEdits(t *testing.T) {
	for _, flag := range []string{"--skip-worktree", "--assume-unchanged"} {
		t.Run(flag, func(t *testing.T) {
			root, backup := t.TempDir(), bareRepo(t)
			c := filepath.Join(root, "ws", "workroot")
			fixtureCheckout(t, c, goneOrigin, backup, 50*24*time.Hour)
			git(t, c, "update-index", flag, "a.txt")
			writeOld(t, filepath.Join(c, "a.txt"), "local settings")
			if out := mustOut(t, c, "status", "--porcelain"); len(out) != 0 {
				t.Fatalf("edit must be invisible to status, got %q", out)
			}
			for _, apply := range []bool{false, true} {
				r := runGC(t, root, backup, apply)[c]
				if r.Action != "skip" || !strings.Contains(r.Reason, "a.txt") {
					t.Fatalf("apply=%v flagged edit not protected: %+v", apply, r)
				}
			}
			if b, _ := os.ReadFile(filepath.Join(c, "a.txt")); string(b) != "local settings" {
				t.Fatalf("edit lost: %q", b)
			}
		})
	}
}

// R1-F04: an object that is present in the backup but reachable from no backup ref is not retained.
func TestWorkspaceGCRejectsUnreachableBackupObjects(t *testing.T) {
	root, backup := t.TempDir(), bareRepo(t)
	c := filepath.Join(root, "ws", "workroot")
	fixtureCheckout(t, c, goneOrigin, "", 50*24*time.Hour)
	git(t, c, "push", "-q", backup, "HEAD:refs/heads/tmp")
	git(t, backup, "update-ref", "-d", "refs/heads/tmp") // pruned branch: objects remain until gc
	head := strings.TrimSpace(string(mustOut(t, c, "rev-parse", "HEAD")))
	if out := mustOut(t, backup, "cat-file", "-t", head); strings.TrimSpace(string(out)) != "commit" {
		t.Fatal("fixture: commit should still be present")
	}
	for _, apply := range []bool{false, true} {
		r := runGC(t, root, backup, apply)[c]
		if r.Action != "skip" || !strings.Contains(r.Reason, "not reachable") {
			t.Fatalf("apply=%v unreachable object accepted: %+v", apply, r)
		}
	}
	if !exists(filepath.Join(c, "a.txt")) {
		t.Fatal("source deleted")
	}
	git(t, c, "push", "-q", backup, "HEAD:refs/heads/kept")
	if r := runGC(t, root, backup, true)[c]; r.Action != "deleted" {
		t.Fatalf("durably backed up checkout rejected: %+v", r)
	}
}

// R1-F05: a workspace root reached through a symlink must still match /proc cwds.
func TestWorkspaceGCSymlinkedRootSeesBusyProcess(t *testing.T) {
	root, backup := t.TempDir(), bareRepo(t)
	c := filepath.Join(root, "ws", "workroot")
	fixtureCheckout(t, c, goneOrigin, backup, 50*24*time.Hour)
	sleeper := exec.Command("sleep", "60")
	sleeper.Dir = c
	if err := sleeper.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sleeper.Process.Kill(); _ = sleeper.Wait() })
	link := filepath.Join(t.TempDir(), "rootlink")
	if err := os.Symlink(root, link); err != nil {
		t.Fatal(err)
	}
	for _, r := range []string{root, link} {
		res, err := WorkspaceGC(context.Background(), WorkspaceGCOptions{Root: r, Gone: []GoneRepo{{Slug: "hollis-labs/loom", Backup: backup}}, MinIdle: 30 * 24 * time.Hour, Apply: true})
		if err != nil {
			t.Fatal(err)
		}
		if len(res) != 1 || res[0].Action != "skip" || !strings.Contains(res[0].Reason, "process working directory") {
			t.Fatalf("root %s: %+v", r, res)
		}
	}
	if !exists(filepath.Join(c, "a.txt")) {
		t.Fatal("busy checkout deleted")
	}
	if _, err := WorkspaceGC(context.Background(), WorkspaceGCOptions{Root: filepath.Join(root, "missing"), MinIdle: time.Hour}); err == nil {
		t.Fatal("unresolvable root must fail")
	}
}

// R1-F06: a check that fails in the final pass is honored, and takes its parents with it.
func TestWorkspaceGCFinalPassHonorsLateFailures(t *testing.T) {
	root, backup := t.TempDir(), bareRepo(t)
	old := 50 * 24 * time.Hour
	outer := filepath.Join(root, "ws", "workroot")
	fixtureCheckout(t, outer, goneOrigin, backup, old)
	inner := filepath.Join(outer, "inner")
	fixtureCheckout(t, inner, goneOrigin, backup, old)
	late := filepath.Join(root, "ws2", "workroot")
	fixtureCheckout(t, late, goneOrigin, backup, old)
	gcPlanHook = func() {
		writeOld(t, filepath.Join(inner, "late.txt"), "appeared after planning")
		writeOld(t, filepath.Join(late, "late.txt"), "late")
	}
	t.Cleanup(func() { gcPlanHook = nil })
	got := runGC(t, root, backup, true)
	for _, p := range []string{inner, outer, late} {
		if got[p].Action != "skip" || !exists(p) {
			t.Fatalf("%s: %+v", p, got[p])
		}
	}
	if !exists(filepath.Join(inner, "late.txt")) || !exists(filepath.Join(late, "late.txt")) {
		t.Fatal("late file lost")
	}
}

func TestWorkspaceGCRejectsNegativeIdle(t *testing.T) {
	if _, err := WorkspaceGC(context.Background(), WorkspaceGCOptions{Root: t.TempDir(), MinIdle: -time.Hour}); err == nil {
		t.Fatal("negative idle accepted")
	}
}

// R2-F01: an annotated tag object present in the backup but reachable from no backup ref is not retained,
// even though the commit it points at is.
func TestWorkspaceGCRejectsUnreachableAnnotatedTag(t *testing.T) {
	root, backup := t.TempDir(), bareRepo(t)
	c := filepath.Join(root, "ws", "workroot")
	fixtureCheckout(t, c, goneOrigin, "", 50*24*time.Hour)
	git(t, c, "tag", "-a", "rel", "-m", "release notes")
	tag := strings.TrimSpace(string(mustOut(t, c, "rev-parse", "refs/tags/rel")))
	git(t, c, "push", "-q", backup, "HEAD:refs/heads/main", "refs/tags/rel:refs/tags/rel")
	git(t, backup, "update-ref", "-d", "refs/tags/rel") // tag pruned on the mirror; branch still keeps the commit
	if out := mustOut(t, backup, "cat-file", "-t", tag); strings.TrimSpace(string(out)) != "tag" {
		t.Fatal("fixture: tag object should still be present")
	}
	for _, apply := range []bool{false, true} {
		r := runGC(t, root, backup, apply)[c]
		if r.Action != "skip" || !strings.Contains(r.Reason, tag) {
			t.Fatalf("apply=%v unreachable tag accepted: %+v", apply, r)
		}
	}
	if !exists(filepath.Join(c, "a.txt")) || strings.TrimSpace(string(mustOut(t, c, "rev-parse", "refs/tags/rel"))) != tag {
		t.Fatal("source damaged")
	}
	git(t, c, "push", "-q", backup, "refs/tags/rel:refs/tags/rel")
	if r := runGC(t, root, backup, true)[c]; r.Action != "deleted" {
		t.Fatalf("retained tag rejected: %+v", r)
	}
}

// R2-F02: files under an uninitialised submodule path are invisible to status and ls-files --others.
func TestWorkspaceGCKeepsFilesUnderUninitialisedSubmodule(t *testing.T) {
	t.Setenv("GIT_CONFIG_COUNT", "1")
	t.Setenv("GIT_CONFIG_KEY_0", "protocol.file.allow")
	t.Setenv("GIT_CONFIG_VALUE_0", "always")
	root, backup := t.TempDir(), bareRepo(t)
	subsrc := filepath.Join(t.TempDir(), "subsrc")
	fixtureCheckout(t, subsrc, "git@github.com:hollis-labs/tools.git", "", time.Hour)
	parent := filepath.Join(t.TempDir(), "parent")
	fixtureCheckout(t, parent, goneOrigin, "", time.Hour)
	git(t, parent, "submodule", "add", "-q", "file://"+subsrc, "dep")
	git(t, parent, "commit", "-qm", "add dep")
	c := filepath.Join(root, "ws", "workroot")
	if out, err := exec.Command("git", "clone", "-q", "file://"+parent, c).CombinedOutput(); err != nil { // not recursive
		t.Fatalf("%v %s", err, out)
	}
	git(t, c, "remote", "set-url", "origin", goneOrigin)
	git(t, c, "push", "-q", backup, "HEAD:refs/heads/main")
	old := time.Now().Add(-50 * 24 * time.Hour)
	for _, f := range []string{"a.txt", ".gitmodules"} {
		_ = os.Chtimes(filepath.Join(c, f), old, old)
	}
	patch := filepath.Join(c, "dep", "patch.diff")
	writeOld(t, patch, "local patch")
	if out := mustOut(t, c, "status", "--porcelain"); len(out) != 0 {
		t.Fatalf("patch must be invisible to status, got %q", out)
	}
	if out := mustOut(t, c, "ls-files", "--others"); len(out) != 0 {
		t.Fatalf("patch must be invisible to ls-files --others, got %q", out)
	}
	for _, apply := range []bool{false, true} {
		r := runGC(t, root, backup, apply, "dep/*")[c]
		if r.Action != "skip" || !strings.Contains(r.Reason, "dep") {
			t.Fatalf("apply=%v file under gitlink not protected: %+v", apply, r)
		}
	}
	if b, _ := os.ReadFile(patch); string(b) != "local patch" {
		t.Fatalf("patch lost: %q", b)
	}
	// an empty submodule directory (plain uninitialised clone) is still removable
	if err := os.Remove(patch); err != nil {
		t.Fatal(err)
	}
	if r := runGC(t, root, backup, true)[c]; r.Action != "deleted" {
		t.Fatalf("empty gitlink dir blocked: %+v", r)
	}
}

// R2-F03: a bare repository has no child .git; its files are listed one by one and an allow pattern
// must not waive the refs it holds.
func TestWorkspaceGCKeepsEmbeddedBareRepository(t *testing.T) {
	root, backup := t.TempDir(), bareRepo(t)
	c := filepath.Join(root, "ws", "workroot")
	fixtureCheckout(t, c, goneOrigin, backup, 50*24*time.Hour)
	staging := filepath.Join(c, ".scratch", "staging.git")
	if out, err := exec.Command("git", "init", "-q", "--bare", staging).CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	git(t, c, "checkout", "-q", "-b", "handoff")
	writeOld(t, filepath.Join(c, "extra.txt"), "unique")
	git(t, c, "add", "extra.txt")
	git(t, c, "commit", "-qm", "unique commit")
	tip := strings.TrimSpace(string(mustOut(t, c, "rev-parse", "HEAD")))
	git(t, c, "push", "-q", staging, "handoff:refs/heads/handoff")
	git(t, c, "checkout", "-q", "-")
	git(t, c, "branch", "-D", "handoff")
	old := time.Now().Add(-50 * 24 * time.Hour)
	_ = filepath.WalkDir(staging, func(path string, d os.DirEntry, err error) error {
		if err == nil {
			_ = os.Chtimes(path, old, old)
		}
		return nil
	})
	_ = os.Chtimes(filepath.Join(c, "extra.txt"), old, old)
	for _, apply := range []bool{false, true} {
		r := runGC(t, root, backup, apply, ".scratch/*")[c]
		if r.Action != "skip" || !strings.Contains(r.Reason, "bare repository") {
			t.Fatalf("apply=%v embedded bare repo not protected: %+v", apply, r)
		}
	}
	if got := strings.TrimSpace(string(mustOut(t, staging, "rev-parse", "refs/heads/handoff"))); got != tip {
		t.Fatalf("staging ref lost: %s", got)
	}
}
