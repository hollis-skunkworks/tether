package workerruntime

import (
	"bytes"
	"context"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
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
	Backup string // bare repo; every local ref of a checkout must resolve here
}

// WorkspaceGCOptions configures one garbage-collection pass over a workspace root.
type WorkspaceGCOptions struct {
	Root    string
	Gone    []GoneRepo
	MinIdle time.Duration
	Apply   bool      // false = report only
	Now     time.Time // zero = time.Now()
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

var harnessUntracked = map[string]bool{".claude/": true, ".mcp.json": true, ".agents/": true}

// WorkspaceGC finds checkouts of gone repositories under opts.Root and removes
// the ones that pass every check, re-evaluated at deletion time:
//  1. the checkout's current origin is a configured gone repo (no saved list),
//  2. its newest non-.git, non-node_modules file is older than MinIdle,
//  3. no process has a working directory inside it,
//  4. it holds no uncommitted or untracked work beyond harness files,
//  5. every local ref, HEAD and stash resolves in the repo's backup,
//  6. it contains no other git checkout that is not itself being removed.
//
// Only the checkout directory is removed; unrelated workspace content is left
// alone. A second pass finds nothing to do.
func WorkspaceGC(ctx context.Context, opts WorkspaceGCOptions) ([]GCResult, error) {
	if opts.Root == "" || !filepath.IsAbs(opts.Root) {
		return nil, fmt.Errorf("workspace gc: root must be an absolute path")
	}
	if opts.Now.IsZero() {
		opts.Now = time.Now()
	}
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
		var checkouts []string
		collectCheckouts(filepath.Join(opts.Root, ws.Name()), 0, &checkouts)
		// deepest first, so nested checkouts go before the checkout holding them
		sort.Slice(checkouts, func(i, j int) bool { return len(checkouts[i]) > len(checkouts[j]) })
		selected := map[string]bool{}
		for _, p := range checkouts {
			res, ok := evaluateCheckout(ctx, p, opts, busy, selected, checkouts)
			if res.Action == "" {
				continue
			}
			if ok {
				selected[p] = true
				if opts.Apply {
					// re-check immediately before removal; never trust the earlier read
					res2, ok2 := evaluateCheckout(ctx, p, opts, busy, selected, checkouts)
					if !ok2 {
						results = append(results, res2)
						delete(selected, p)
						continue
					}
					if err := removeCheckout(p); err != nil {
						res.Action, res.Reason = "skip", "remove failed: "+err.Error()
						delete(selected, p)
					} else {
						res.Action = "deleted"
					}
				}
			}
			results = append(results, res)
		}
	}
	return results, nil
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

func evaluateCheckout(ctx context.Context, p string, opts WorkspaceGCOptions, busy []string, selected map[string]bool, all []string) (GCResult, bool) {
	res := GCResult{Path: p, Action: "skip"}
	origin := gitOut(ctx, p, "config", "--get", "remote.origin.url")
	gone := matchGone(opts.Gone, origin)
	if gone == nil {
		res.Action = "" // not ours: not even reported
		return res, false
	}
	res.Slug = gone.Slug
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
	if dirty := dirtyPaths(ctx, p); len(dirty) > 0 {
		res.Reason = fmt.Sprintf("uncommitted or untracked work (%d paths, e.g. %s)", len(dirty), dirty[0])
		return res, false
	}
	if gone.Backup == "" {
		res.Reason = "no backup configured"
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
	cmd := exec.CommandContext(ctx, "git", append([]string{"-C", dir}, args...)...)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0", "GIT_NO_LAZY_FETCH=1")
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

func dirtyPaths(ctx context.Context, p string) []string {
	out, err := gitRun(ctx, p, "status", "--porcelain")
	if err != nil {
		return []string{"git status failed"}
	}
	var dirty []string
	for _, l := range strings.Split(out, "\n") {
		if len(l) < 4 {
			continue
		}
		path := l[3:]
		if strings.HasPrefix(l, "?? ") && harnessUntracked[path] {
			continue
		}
		dirty = append(dirty, path)
	}
	return dirty
}

// missingFromBackup returns the first object a checkout carries that the backup lacks.
func missingFromBackup(ctx context.Context, p, backup string) string {
	var shas []string
	refs, err := gitRun(ctx, p, "for-each-ref", "--format=%(objectname)")
	if err != nil {
		return "git for-each-ref failed"
	}
	shas = append(shas, strings.Fields(refs)...)
	if head := gitOut(ctx, p, "rev-parse", "-q", "--verify", "HEAD"); head != "" {
		shas = append(shas, head)
	}
	for _, s := range shas {
		if _, err := gitRun(ctx, backup, "cat-file", "-e", s); err != nil {
			return s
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
