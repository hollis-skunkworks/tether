package workerruntime

import (
	"bytes"
	"context"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	pathpkg "path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// GoneRepo names a repository that no longer exists at its remote and the bare
// repository that holds a verified copy of everything a checkout could carry.
type GoneRepo struct {
	Slug   string // owner/repo, matched against the checkout's CURRENT origin
	Backup string // independent bare repo; every ref, HEAD and stash of a checkout must resolve here
}

// WorkspaceGCOptions configures one garbage-collection pass over a workspace root.
type WorkspaceGCOptions struct {
	Root    string
	Gone    []GoneRepo
	MinIdle time.Duration
	Apply   bool // false = report only
	// AllowUntracked lists untracked-or-ignored file patterns (path.Match, relative to the checkout;
	// "dir/*" also covers everything below dir, "**/name" matches name at any depth) the operator asserts
	// are engine-planted or disposable caches. There are no built-in exemptions: every untracked AND
	// git-ignored file not matched by a pattern blocks removal.
	AllowUntracked []string
	Now            time.Time // zero = time.Now()
}

// GCResult is the decision for one checkout.
type GCResult struct {
	Path     string
	Slug     string
	IdleDays int
	Action   string // "delete", "deleted", "skip"
	Reason   string
}

const maxGCDepth = 8

// gcPlanHook is a test seam called between planning and the final verification pass.
var gcPlanHook func()

// WorkspaceGC finds checkouts of gone repositories under opts.Root and removes
// the ones that pass every check:
//  1. the checkout's current origin is a configured gone repo (no saved list),
//  2. it is a standalone main repository: not a linked worktree or submodule,
//     and no other worktree is registered against it (fail closed on errors),
//  3. its newest non-.git, non-node_modules file is older than MinIdle,
//  4. no process has a working directory inside it,
//  5. it has no uncommitted work and no untracked or git-ignored file other than
//     an operator-allowed pattern (every such file is enumerated individually),
//  6. every local ref, HEAD and stash entry resolves in an independent, complete
//     (not shallow, not partial/promisor) bare backup that lives outside the
//     checkout and borrows no objects, and every object reachable from those
//     tips is present in it without lazy fetching,
//  7. it contains no other git checkout that is not itself being removed.
//
// One plan is computed before anything is changed, in report and apply mode
// alike; apply re-verifies the plan (narrowing only) and then removes exactly
// that set. Only checkout directories are removed; a second pass finds nothing.
func WorkspaceGC(ctx context.Context, opts WorkspaceGCOptions) ([]GCResult, error) {
	if opts.Root == "" || !filepath.IsAbs(opts.Root) {
		return nil, fmt.Errorf("workspace gc: root must be an absolute path")
	}
	if opts.MinIdle < 0 {
		return nil, fmt.Errorf("workspace gc: idle threshold must not be negative")
	}
	if opts.Now.IsZero() {
		opts.Now = time.Now()
	}
	// canonicalize the root so checkout paths compare equal to /proc/<pid>/cwd (always symlink-free)
	canon, err := filepath.EvalSymlinks(opts.Root)
	if err != nil {
		return nil, fmt.Errorf("workspace gc: cannot resolve root: %w", err)
	}
	opts.Root = canon
	wss, err := os.ReadDir(opts.Root)
	if err != nil {
		return nil, err
	}
	busy := processCwds()
	var results []GCResult
	for _, ws := range wss {
		if !ws.IsDir() {
			continue
		}
		var all []string
		collectCheckouts(filepath.Join(opts.Root, ws.Name()), 0, &all)
		// deepest first, so nested checkouts are decided before the checkout holding them
		sort.Slice(all, func(i, j int) bool { return len(all[i]) > len(all[j]) })
		var gone []string
		for _, p := range all {
			if matchGone(opts.Gone, gitOut(ctx, p, "config", "--get", "remote.origin.url")) != nil {
				gone = append(gone, p)
			}
		}
		sel := map[string]bool{}
		for _, p := range planFixpoint(ctx, gone, gone, all, opts, busy) {
			sel[p] = true
		}
		if gcPlanHook != nil {
			gcPlanHook()
		}
		// Final verification pass, identical in preview and apply: every member is evaluated
		// against the selected set; a failure removes it (and so may invalidate its parents)
		// until the set is stable. Nothing is removed before this settles.
		var final map[string]GCResult
		var finalOK map[string]bool
		for changed := true; changed; {
			changed = false
			final, finalOK = map[string]GCResult{}, map[string]bool{}
			for _, p := range gone {
				res, ok := evaluateCheckout(ctx, p, opts, busy, sel, all)
				final[p], finalOK[p] = res, ok
				if sel[p] && !ok {
					delete(sel, p)
					changed = true
				}
			}
		}
		for _, p := range gone {
			res := final[p]
			if sel[p] {
				res.Action = "delete"
				if opts.Apply {
					if err := removeCheckout(p); err != nil {
						res.Action, res.Reason = "skip", "remove failed: "+err.Error()
					} else {
						res.Action = "deleted"
					}
				}
			} else if finalOK[p] {
				res.Action, res.Reason = "skip", "plan changed during verification"
			}
			results = append(results, res)
		}
	}
	return results, nil
}

// planFixpoint returns the largest subset of start (deepest first) in which every
// member passes evaluateCheckout given that same subset as "being removed".
func planFixpoint(ctx context.Context, gone, start, all []string, opts WorkspaceGCOptions, busy []string) []string {
	sel := map[string]bool{}
	for _, p := range start {
		sel[p] = true
	}
	for changed := true; changed; {
		changed = false
		for _, p := range gone {
			if !sel[p] {
				continue
			}
			if _, ok := evaluateCheckout(ctx, p, opts, busy, sel, all); !ok {
				delete(sel, p)
				changed = true
			}
		}
	}
	var out []string
	for _, p := range gone {
		if sel[p] {
			out = append(out, p)
		}
	}
	return out
}

func collectCheckouts(dir string, depth int, out *[]string) {
	if depth > maxGCDepth {
		return
	}
	if _, err := os.Lstat(filepath.Join(dir, ".git")); err == nil {
		*out = append(*out, dir)
	}
	ents, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range ents {
		if !e.IsDir() || e.Type()&fs.ModeSymlink != 0 {
			continue
		}
		switch e.Name() {
		case ".git", "node_modules":
			continue
		}
		collectCheckouts(filepath.Join(dir, e.Name()), depth+1, out)
	}
}

// evaluateCheckout decides one gone-repo checkout, pure with respect to the disk.
// selected is the set being removed alongside it.
func evaluateCheckout(ctx context.Context, p string, opts WorkspaceGCOptions, busy []string, selected map[string]bool, all []string) (GCResult, bool) {
	res := GCResult{Path: p, Action: "skip"}
	gone := matchGone(opts.Gone, gitOut(ctx, p, "config", "--get", "remote.origin.url"))
	if gone == nil {
		res.Reason = "origin is no longer a gone repo"
		return res, false
	}
	res.Slug = gone.Slug
	if fi, err := os.Lstat(filepath.Join(p, ".git")); err != nil || !fi.IsDir() {
		res.Reason = "linked worktree or submodule (.git is not a directory): group not checked"
		return res, false
	}
	wt, err := gitRun(ctx, p, "worktree", "list", "--porcelain")
	if err != nil {
		res.Reason = "cannot list worktrees: " + err.Error()
		return res, false
	}
	if n := strings.Count("\n"+wt, "\nworktree "); n != 1 {
		res.Reason = fmt.Sprintf("%d worktrees registered against this repository: group not checked", n)
		return res, false
	}
	newest, err := newestFile(p)
	if err != nil {
		res.Reason = "cannot scan: " + err.Error()
		return res, false
	}
	idle := opts.Now.Sub(newest)
	res.IdleDays = int(idle.Hours() / 24)
	if idle < opts.MinIdle {
		res.Reason = fmt.Sprintf("active: newest file %d days old", res.IdleDays)
		return res, false
	}
	for _, c := range busy {
		if c == p || strings.HasPrefix(c, p+string(os.PathSeparator)) {
			res.Reason = "process working directory inside checkout"
			return res, false
		}
	}
	for _, other := range all {
		if other != p && strings.HasPrefix(other, p+string(os.PathSeparator)) && !selected[other] {
			res.Reason = "contains another checkout that is not being removed: " + other
			return res, false
		}
	}
	if why := submoduleRepos(p); why != "" {
		res.Reason = why
		return res, false
	}
	if dirty := dirtyPaths(ctx, p, opts.AllowUntracked, selected); len(dirty) > 0 {
		res.Reason = fmt.Sprintf("uncommitted or untracked work (%d paths, e.g. %s)", len(dirty), dirty[0])
		return res, false
	}
	if gone.Backup == "" {
		res.Reason = "no backup configured"
		return res, false
	}
	if why := backupProblem(ctx, p, gone.Backup); why != "" {
		res.Reason = "backup unusable: " + why
		return res, false
	}
	if missing := missingFromBackup(ctx, p, gone.Backup); missing != "" {
		res.Reason = "not in backup: " + missing
		return res, false
	}
	res.Action = "delete"
	res.Reason = "gone repo, idle, clean, fully backed up"
	return res, true
}

// submoduleRepos reports repositories retained under .git/modules (initialised or deinitialised
// submodules keep their own refs and objects there); they are not certified by the parent's backup.
func submoduleRepos(p string) string {
	ents, err := os.ReadDir(filepath.Join(p, ".git", "modules"))
	if os.IsNotExist(err) {
		return ""
	}
	if err != nil {
		return "cannot inspect .git/modules: " + err.Error()
	}
	if len(ents) > 0 {
		return "submodule repositories retained under .git/modules (" + ents[0].Name() + "): not certified independently"
	}
	return ""
}

func matchGone(gone []GoneRepo, origin string) *GoneRepo {
	slug := originSlug(origin)
	if slug == "" {
		return nil
	}
	for i := range gone {
		if strings.EqualFold(gone[i].Slug, slug) {
			return &gone[i]
		}
	}
	return nil
}

var originRE = regexp.MustCompile(`(?:[:/])([^/:]+/[^/:]+?)(?:\.git)?/?$`)

func originSlug(u string) string {
	u = strings.TrimSpace(u)
	if u == "" {
		return ""
	}
	if m := originRE.FindStringSubmatch(u); m != nil {
		return m[1]
	}
	return ""
}

func gitOut(ctx context.Context, dir string, args ...string) string {
	out, _ := gitRun(ctx, dir, args...)
	return strings.TrimSpace(out)
}

func gitRun(ctx context.Context, dir string, args ...string) (string, error) {
	return gitRunIn(ctx, dir, "", args...)
}

func gitRunIn(ctx context.Context, dir, stdin string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", append([]string{"-C", dir}, args...)...)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "GIT_NO_LAZY_FETCH=1")
	if stdin != "" {
		cmd.Stdin = strings.NewReader(stdin)
	}
	var stdout bytes.Buffer
	cmd.Stdout = &stdout
	err := cmd.Run()
	return stdout.String(), err
}

func newestFile(root string) (time.Time, error) {
	var newest time.Time
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil // unreadable entries do not make a tree look active
		}
		if d.IsDir() && (d.Name() == ".git" || d.Name() == "node_modules") {
			return filepath.SkipDir
		}
		if d.Type().IsRegular() {
			if info, e := d.Info(); e == nil && info.ModTime().After(newest) {
				newest = info.ModTime()
			}
		}
		return nil
	})
	if newest.IsZero() {
		newest = time.Now() // nothing to date it by: treat as active
	}
	return newest, err
}

// dirtyPaths lists tracked changes and every individual untracked or git-ignored file that is
// not matched by an allowed pattern. `git status` hides ignored files, so they are enumerated
// with `git ls-files --others` WITHOUT the standard exclusions. Entries that are whole
// checkouts being removed in the same plan do not count.
func dirtyPaths(ctx context.Context, p string, allow []string, selected map[string]bool) []string {
	out, err := gitRun(ctx, p, "status", "--porcelain", "-z", "--untracked-files=no")
	if err != nil {
		return []string{"git status failed"}
	}
	var dirty []string
	parts := strings.Split(out, "\x00")
	for i := 0; i < len(parts); i++ {
		e := parts[i]
		if len(e) < 4 {
			continue
		}
		code, path := e[:2], e[3:]
		if code[0] == 'R' || code[0] == 'C' {
			i++ // the original path follows as its own field
		}
		dirty = append(dirty, path)
	}
	// tracked entries whose working-tree edits git deliberately ignores (skip-worktree, assume-unchanged)
	// are invisible to status: anything other than a plain cached entry ('H') blocks removal.
	tracked, err := gitRun(ctx, p, "ls-files", "-v", "-z")
	if err != nil {
		return append(dirty, "git ls-files -v failed")
	}
	for _, e := range strings.Split(tracked, "\x00") {
		if len(e) >= 3 && e[0] != 'H' {
			dirty = append(dirty, e[2:]+" (tracked, flagged "+e[:1]+": skip-worktree/assume-unchanged/other)")
		}
	}
	// gitlinks (submodule paths): whatever sits under one is invisible to status and ls-files and is
	// not part of the parent's backup. Any populated or uninspectable gitlink path blocks removal.
	stage, err := gitRun(ctx, p, "ls-files", "--stage", "-z")
	if err != nil {
		return append(dirty, "git ls-files --stage failed")
	}
	for _, e := range strings.Split(stage, "\x00") {
		mode, rest, ok := strings.Cut(e, " ")
		if !ok || mode != "160000" {
			continue
		}
		_, path, ok := strings.Cut(rest, "\t")
		if !ok {
			dirty = append(dirty, "unparseable gitlink entry")
			continue
		}
		ents, err := os.ReadDir(filepath.Join(p, filepath.FromSlash(path)))
		switch {
		case os.IsNotExist(err):
		case err != nil:
			dirty = append(dirty, path+" (gitlink, cannot inspect)")
		case len(ents) > 0:
			dirty = append(dirty, path+" (populated submodule path)")
		}
	}
	others, err := gitRun(ctx, p, "ls-files", "--others", "-z")
	if err != nil {
		return append(dirty, "git ls-files failed")
	}
	entries := strings.Split(others, "\x00")
	// A bare repository has no child .git, so git lists its files individually. Find them by their HEAD
	// file and block: their refs are not in this checkout's backup, and no pattern may waive them.
	seenBare := map[string]bool{}
	for _, path := range entries {
		if path != "HEAD" && !strings.HasSuffix(path, "/HEAD") {
			continue
		}
		dir := pathpkg.Dir(path)
		if seenBare[dir] || selected[filepath.Join(p, dir)] {
			continue
		}
		if gitOut(ctx, filepath.Join(p, filepath.FromSlash(dir)), "rev-parse", "--is-bare-repository") == "true" &&
			gitOut(ctx, filepath.Join(p, filepath.FromSlash(dir)), "rev-parse", "--git-dir") == "." {
			seenBare[dir] = true
			dirty = append(dirty, dir+"/ (embedded bare repository)")
		}
	}
	for _, path := range entries {
		if path == "" {
			continue
		}
		// An embedded repository is reported as one directory entry ("dir/"). Its refs are not
		// covered by this checkout's backup, so it blocks removal unless it is itself being removed;
		// no allowed pattern can waive it (discovery depth and node_modules skipping cannot hide it).
		if strings.HasSuffix(path, "/") {
			if !selected[filepath.Join(p, strings.TrimSuffix(path, "/"))] {
				dirty = append(dirty, path+" (embedded repository)")
			}
			continue
		}
		if disposable(path, allow) {
			continue
		}
		dirty = append(dirty, path)
	}
	return dirty
}

func disposable(path string, allow []string) bool {
	for _, pat := range allow {
		if strings.HasPrefix(pat, "**/") {
			// name pattern at any depth: try every suffix that starts at a path component
			rest := strings.TrimPrefix(pat, "**/")
			for cand := path; ; {
				if allowMatch(rest, cand) {
					return true
				}
				i := strings.Index(cand, "/")
				if i < 0 {
					break
				}
				cand = cand[i+1:]
			}
			continue
		}
		if allowMatch(pat, path) {
			return true
		}
	}
	return false
}

func allowMatch(pat, path string) bool {
	if ok, _ := pathpkg.Match(pat, path); ok {
		return true
	}
	return strings.HasSuffix(pat, "/*") && strings.HasPrefix(path, strings.TrimSuffix(pat, "*"))
}

// backupProblem rejects a backup that is not an independent bare repository.
func backupProblem(ctx context.Context, p, backup string) string {
	// make both absolute BEFORE resolving symlinks: a relative backup path would otherwise be
	// compared as-is and slip past the containment check below.
	backupAbs, err := filepath.Abs(backup)
	if err != nil {
		return "not accessible"
	}
	b, err := filepath.EvalSymlinks(backupAbs)
	if err != nil {
		return "not accessible"
	}
	pAbs, err := filepath.Abs(p)
	if err != nil {
		return "cannot resolve checkout"
	}
	src, err := filepath.EvalSymlinks(pAbs)
	if err != nil {
		return "cannot resolve checkout"
	}
	if b == src || strings.HasPrefix(b, src+string(os.PathSeparator)) {
		return "backup lives inside the checkout being deleted"
	}
	if gitOut(ctx, b, "rev-parse", "--is-bare-repository") != "true" {
		return "not a bare repository"
	}
	for _, f := range []string{"alternates", "http-alternates"} {
		ap := gitOut(ctx, b, "rev-parse", "--git-path", "objects/info/"+f)
		if !filepath.IsAbs(ap) {
			ap = filepath.Join(b, ap)
		}
		if fi, err := os.Stat(ap); err == nil && fi.Size() > 0 {
			return "borrows objects from another repository (" + f + ")"
		}
	}
	if fi, err := os.Stat(filepath.Join(b, "shallow")); err == nil && fi.Size() > 0 {
		return "shallow"
	}
	// partial (blobless/treeless/promisor) clones lazily fetch missing objects from their origin,
	// which is no backup at all once that origin is gone.
	if gitOut(ctx, b, "config", "--get", "extensions.partialclone") != "" {
		return "partial clone (extensions.partialclone)"
	}
	if gitOut(ctx, b, "config", "--get-regexp", `^remote\..*\.(promisor|partialclonefilter)$`) != "" {
		return "partial clone (promisor remote)"
	}
	if pk, _ := filepath.Glob(filepath.Join(b, "objects", "pack", "*.promisor")); len(pk) > 0 {
		return "partial clone (promisor packs)"
	}
	return ""
}

// missingFromBackup returns the first object a checkout carries that the backup lacks:
// every ref, HEAD and every stash entry (older stashes are reachable only from the reflog).
func missingFromBackup(ctx context.Context, p, backup string) string {
	var shas []string
	refs, err := gitRun(ctx, p, "for-each-ref", "--format=%(objectname)")
	if err != nil {
		return "git for-each-ref failed"
	}
	shas = append(shas, strings.Fields(refs)...)
	stashes, err := gitRun(ctx, p, "stash", "list", "--format=%H")
	if err != nil {
		return "git stash list failed"
	}
	shas = append(shas, strings.Fields(stashes)...)
	if head := gitOut(ctx, p, "rev-parse", "-q", "--verify", "HEAD"); head != "" {
		shas = append(shas, head)
	}
	for _, s := range shas {
		if _, err := gitRun(ctx, backup, "cat-file", "-e", s); err != nil {
			return s
		}
	}
	// every required tip must be kept by a durable backup ref: an object that is merely present
	// but unreachable (pruned branch, force push) is collectable by gc and absent from a fresh mirror.
	if len(shas) > 0 {
		refs, err := gitRun(ctx, backup, "for-each-ref", "--format=^%(objectname)")
		if err != nil {
			return "cannot list backup refs"
		}
		out, err := gitRunIn(ctx, backup, strings.Join(shas, "\n")+"\n"+refs, "rev-list", "--objects", "--no-object-names", "--stdin")
		if err != nil {
			return "cannot verify reachability from backup refs"
		}
		// object traversal (not commits only) so an annotated tag whose ref was pruned is caught too
		if u := strings.Fields(out); len(u) > 0 {
			return u[0] + " (present in backup but not reachable from any backup ref)"
		}
	}
	// every object reachable from the required tips must be stored locally in the backup,
	// not merely the tip commits; lazy fetch is disabled so a missing blob is reported, not fetched.
	if len(shas) > 0 {
		out, err := gitRunIn(ctx, backup, strings.Join(shas, "\n")+"\n", "rev-list", "--objects", "--missing=print", "--stdin")
		if err != nil {
			return "incomplete history (rev-list failed)"
		}
		for _, l := range strings.Split(out, "\n") {
			if strings.HasPrefix(l, "?") {
				return "object " + strings.TrimPrefix(strings.Fields(l)[0], "?") + " (missing from backup)"
			}
		}
	}
	return ""
}

// processCwds lists the working directories of running processes (Linux).
func processCwds() []string {
	var out []string
	ents, _ := os.ReadDir("/proc")
	for _, e := range ents {
		if _, err := strconv.Atoi(e.Name()); err != nil {
			continue
		}
		if c, err := os.Readlink(filepath.Join("/proc", e.Name(), "cwd")); err == nil {
			out = append(out, c)
		}
	}
	return out
}

// removeCheckout deletes one checkout directory, making read-only trees (Go
// module cache, chmod a-w checkouts) writable first. A workroot checkout is
// recreated empty because the engine expects the directory.
func removeCheckout(p string) error {
	_ = filepath.WalkDir(p, func(path string, d fs.DirEntry, err error) error {
		if err == nil && d.IsDir() {
			_ = os.Chmod(path, 0o700)
		}
		return nil
	})
	if err := os.RemoveAll(p); err != nil {
		return err
	}
	if filepath.Base(p) == "workroot" {
		return os.Mkdir(p, 0o700)
	}
	return nil
}
