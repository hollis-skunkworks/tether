// Package wsfacts reads the facts of a prepared workspace source on this host (CW-20261219-0017):
// whether its worker mirror (MIRROR.json, schema worker-mirror/1) is present, how old it is, and
// whether each mirrored repository is clean and at the commit the manifest pins. Ops reads them
// through GET /presence/v1/workspaces before it launches a worker whose workspace.source is on a
// remote host.
//
// It only reads. A source must resolve (symlinks evaluated) inside one of the host's configured
// fact roots, and every repository path in the manifest must resolve inside the source; an entry
// that escapes, or whose local git config could run a command or read another file, is reported
// with an error and never status'd. No file content is returned other than the parsed manifest
// fields (never a remote URL), and git runs with the host's GIT_* environment and its system and
// global config removed, no hooks, no fsmonitor, no prompt and no optional locks.
package wsfacts

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// Schema is the MIRROR.json schema this package reads.
const Schema = "worker-mirror/1"

// ManifestName is the manifest at the top of a mirror.
const ManifestName = "MIRROR.json"

const (
	// GitTimeout bounds the git commands for one repository.
	GitTimeout = 10 * time.Second
	// MaxManifestBytes bounds how much of MIRROR.json is read.
	MaxManifestBytes = 1 << 20
	// MaxRepos bounds how many manifest repositories are inspected in one request.
	MaxRepos = 64
)

var (
	// ErrNotConfigured: the host has no fact roots, so no source can be read.
	ErrNotConfigured = errors.New("wsfacts: no workspace fact roots are configured on this host")
	// ErrInvalid: the source is not an absolute path.
	ErrInvalid = errors.New("wsfacts: invalid source")
	// ErrOutsideRoots: the source does not resolve inside a configured fact root.
	ErrOutsideRoots = errors.New("wsfacts: source is outside the workspace fact roots")
	// ErrNotFound: the source names a path inside a fact root that does not exist.
	ErrNotFound = errors.New("wsfacts: source not found")
)

// Report is the answer for one source. Complete is true only when MIRROR.json was present and
// parsed with the known schema, no repo was left out by MaxRepos, and every listed repo was
// inspected without an error.
type Report struct {
	Source     string   `json:"source"`
	Resolved   string   `json:"resolved"`
	ObservedAt string   `json:"observed_at"`
	Complete   bool     `json:"complete"`
	Mirror     Mirror   `json:"mirror"`
	Repos      []Actual `json:"repos"`
}

// Mirror is the parsed MIRROR.json. SHA256 is the digest of the file's bytes.
type Mirror struct {
	Present     bool           `json:"present"`
	SHA256      string         `json:"sha256,omitempty"`
	Schema      string         `json:"schema,omitempty"`
	Profile     string         `json:"profile,omitempty"`
	RefreshedAt string         `json:"refreshed_at,omitempty"`
	AgeSeconds  *int64         `json:"age_seconds,omitempty"`
	Repos       []ManifestRepo `json:"repos"`
	// Go is the manifest's Go module cache record, when the refresh filled one (mirror_refresh.py
	// writes it only after every module download for this commit succeeded). Absent: not filled.
	Go    *GoCache `json:"go,omitempty"`
	Error string   `json:"error,omitempty"`
}

// GoCache is the passed-through part of MIRROR.json's "go" record: where the shared module cache is,
// how many Go modules were filled for this commit, whether all succeeded, and when. The module list
// and the go binary path are not passed (CW-20261219-0017, the Ops preflight contract).
type GoCache struct {
	Modcache string `json:"modcache"`
	Modules  int    `json:"modules"`
	Complete bool   `json:"complete"`
	FilledAt string `json:"filled_at,omitempty"`
}

// ManifestRepo is one repository as the manifest pins it.
type ManifestRepo struct {
	Name   string `json:"name"`
	Path   string `json:"path"`
	Ref    string `json:"ref"`
	Commit string `json:"commit"`
	Clean  bool   `json:"clean"`
}

// Actual is one manifest repository as found on disk. With Error set, Head and Dirty are not facts
// and MatchesManifest is false; Hooks, Alternates and RemoteURLHasUserinfo are reported as far as
// they were read before the repo was refused.
type Actual struct {
	Name            string `json:"name"`
	Path            string `json:"path"`
	Head            string `json:"head"`
	MatchesManifest bool   `json:"matches_manifest"`
	// Dirty is the number of `git status --porcelain` entries.
	Dirty int `json:"dirty"`
	// RemoteURLHasUserinfo: remote.origin.url in the repo's local config is an http(s) URL with
	// userinfo (a user name or credential) before the host. The URL itself is never returned.
	RemoteURLHasUserinfo bool `json:"remote_url_has_userinfo"`
	// Hooks is the number of entries in .git/hooks whose names do not end in .sample.
	Hooks int `json:"hooks"`
	// Alternates: .git/objects/info/alternates or http-alternates exists (the repo is refused).
	Alternates bool   `json:"alternates"`
	Error      string `json:"error,omitempty"`
}

// Observe reports the facts of source. roots are the host's configured fact roots; each is
// resolved (symlinks evaluated) on every call, and one that does not resolve is skipped.
func Observe(ctx context.Context, roots []string, source string) (Report, error) {
	if len(roots) == 0 {
		return Report{}, ErrNotConfigured
	}
	if source == "" || !filepath.IsAbs(source) {
		return Report{}, fmt.Errorf("%w: source %q is not absolute", ErrInvalid, source)
	}
	resolvedRoots := make([]string, 0, len(roots))
	for _, r := range roots {
		if !filepath.IsAbs(r) {
			continue
		}
		if rr, err := filepath.EvalSymlinks(r); err == nil {
			resolvedRoots = append(resolvedRoots, rr)
		}
	}
	resolved, err := filepath.EvalSymlinks(source)
	if err != nil {
		// Say "not found" only for a path that names somewhere inside a root, so the route
		// cannot be used to probe for paths elsewhere on the host.
		clean := filepath.Clean(source)
		for _, r := range append(append([]string{}, roots...), resolvedRoots...) {
			if filepath.IsAbs(r) && within(filepath.Clean(r), clean) {
				return Report{}, fmt.Errorf("%w: %s", ErrNotFound, source)
			}
		}
		return Report{}, ErrOutsideRoots
	}
	inside := false
	for _, r := range resolvedRoots {
		if within(r, resolved) {
			inside = true
			break
		}
	}
	if !inside {
		return Report{}, ErrOutsideRoots
	}
	fi, err := os.Stat(resolved)
	if err != nil || !fi.IsDir() {
		return Report{}, fmt.Errorf("%w: source is not a directory", ErrInvalid)
	}

	now := time.Now().UTC()
	rep := Report{Source: source, Resolved: resolved, ObservedAt: now.Format(time.RFC3339),
		Mirror: Mirror{Repos: []ManifestRepo{}}, Repos: []Actual{}}
	data, present, err := readManifest(filepath.Join(resolved, ManifestName))
	rep.Mirror.Present = present
	if !present {
		return rep, nil
	}
	if err != nil {
		rep.Mirror.Error = err.Error()
		return rep, nil
	}
	sum := sha256.Sum256(data)
	rep.Mirror.SHA256 = hex.EncodeToString(sum[:])
	var m struct {
		Schema      string   `json:"schema"`
		Profile     string   `json:"profile"`
		RefreshedAt string   `json:"refreshed_at"`
		Go          *GoCache `json:"go"`
		Repos       []struct {
			Name   string `json:"name"`
			Path   string `json:"path"`
			Ref    string `json:"ref"`
			Commit string `json:"commit"`
			Clean  bool   `json:"clean"`
		} `json:"repos"`
	}
	if err := json.Unmarshal(data, &m); err != nil {
		rep.Mirror.Error = "MIRROR.json is not valid JSON"
		return rep, nil
	}
	rep.Mirror.Schema = m.Schema
	if m.Schema != Schema {
		rep.Mirror.Error = fmt.Sprintf("unknown schema %q (want %q)", m.Schema, Schema)
		return rep, nil
	}
	rep.Mirror.Profile, rep.Mirror.RefreshedAt = m.Profile, m.RefreshedAt
	rep.Mirror.Go = m.Go
	if t, err := time.Parse(time.RFC3339, m.RefreshedAt); err == nil {
		age := int64(now.Sub(t) / time.Second)
		rep.Mirror.AgeSeconds = &age
	} else {
		rep.Mirror.Error = "refreshed_at is not an RFC 3339 time"
	}
	repos := m.Repos
	if len(repos) > MaxRepos {
		repos = repos[:MaxRepos]
		rep.Mirror.Error = fmt.Sprintf("the manifest lists %d repos; only the first %d are inspected", len(m.Repos), MaxRepos)
	}
	complete := len(repos) == len(m.Repos)
	for _, r := range repos {
		rep.Mirror.Repos = append(rep.Mirror.Repos, ManifestRepo{Name: r.Name, Path: r.Path, Ref: r.Ref, Commit: r.Commit, Clean: r.Clean})
		a := Actual{Name: r.Name, Path: r.Path}
		dir, err := repoDir(resolved, r.Path)
		if err == nil {
			err = inspect(ctx, dir, &a)
		}
		if err != nil {
			a.Head, a.Dirty, a.Error = "", 0, err.Error()
			complete = false
		} else {
			a.MatchesManifest = r.Commit != "" && strings.EqualFold(a.Head, r.Commit)
		}
		rep.Repos = append(rep.Repos, a)
	}
	rep.Complete = complete
	return rep, nil
}

// within reports whether path is root or below it. Both must be clean absolute paths.
func within(root, path string) bool {
	rel, err := filepath.Rel(root, path)
	if err != nil || filepath.IsAbs(rel) {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// readManifest reads MIRROR.json: a regular file, not a link (a link could point anywhere on the
// host), and at most MaxManifestBytes. present is false only when nothing is there.
func readManifest(name string) (data []byte, present bool, err error) {
	fi, err := os.Lstat(name)
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, true, errors.New("MIRROR.json cannot be read")
	}
	if !fi.Mode().IsRegular() {
		return nil, true, errors.New("MIRROR.json is not a regular file")
	}
	f, err := os.Open(name)
	if err != nil {
		return nil, true, errors.New("MIRROR.json cannot be read")
	}
	defer f.Close()
	if ofi, err := f.Stat(); err != nil || !os.SameFile(fi, ofi) {
		return nil, true, errors.New("MIRROR.json changed while it was read")
	}
	data, err = io.ReadAll(io.LimitReader(f, MaxManifestBytes+1))
	if err != nil {
		return nil, true, errors.New("MIRROR.json cannot be read")
	}
	if len(data) > MaxManifestBytes {
		return nil, true, fmt.Errorf("MIRROR.json is larger than %d bytes", MaxManifestBytes)
	}
	return data, true, nil
}

// repoDir resolves a manifest repository path inside the resolved source: relative, no ".."
// escape, and no link leading out of the source.
func repoDir(source, rel string) (string, error) {
	if rel == "" {
		return "", errors.New("path is empty")
	}
	if filepath.IsAbs(rel) {
		return "", errors.New("path must be relative to the source")
	}
	joined := filepath.Join(source, rel)
	if !within(source, joined) {
		return "", errors.New("path escapes the source")
	}
	dir, err := filepath.EvalSymlinks(joined)
	if err != nil {
		return "", errors.New("path does not exist")
	}
	if !within(source, dir) {
		return "", errors.New("path escapes the source through a link")
	}
	fi, err := os.Stat(dir)
	if err != nil || !fi.IsDir() {
		return "", errors.New("path is not a directory")
	}
	// The repository must be self-contained, as mirror_refresh.py leaves it: a plain .git
	// directory (a link or a gitdir: file could lead out of the source, and without one git would
	// search the parent directories). inspect checks what is inside it.
	if gfi, err := os.Lstat(filepath.Join(dir, ".git")); err != nil || !gfi.IsDir() {
		return "", errors.New("path is not a git repository with a plain .git directory")
	}
	return dir, nil
}

// inspect fills a with the facts of the repository at dir (a plain .git directory inside the
// source): its hooks and alternates, whether its remote URL carries userinfo, then HEAD and the
// number of status entries. It refuses, with an error, a repo whose .git reaches elsewhere
// (commondir, gitdir, alternates), whose hooks directory is not a plain directory, or whose local
// config has a banned key; such a repo is never status'd.
func inspect(ctx context.Context, dir string, a *Actual) error {
	gitDir := filepath.Join(dir, ".git")
	for _, rel := range []string{"objects/info/alternates", "objects/info/http-alternates"} {
		if _, err := os.Lstat(filepath.Join(gitDir, rel)); err == nil {
			a.Alternates = true
		}
	}
	hooksOK := true
	if hfi, err := os.Lstat(filepath.Join(gitDir, "hooks")); err == nil {
		if !hfi.IsDir() {
			hooksOK = false
		} else if entries, err := os.ReadDir(filepath.Join(gitDir, "hooks")); err == nil {
			for _, e := range entries {
				if !strings.HasSuffix(e.Name(), ".sample") {
					a.Hooks++
				}
			}
		}
	}
	// With commondir or gitdir the repo's config (and everything else) lives elsewhere: refuse
	// before git reads anything.
	for _, rel := range []string{"commondir", "gitdir"} {
		if _, err := os.Lstat(filepath.Join(gitDir, rel)); err == nil {
			return fmt.Errorf(".git/%s points outside the repository", rel)
		}
	}
	bin, err := exec.LookPath("git")
	if err != nil {
		return errors.New("git is not available on this host")
	}
	ctx, cancel := context.WithTimeout(ctx, GitTimeout)
	defer cancel()
	// The repo's own config is read first: a key that could run a command, pull in another file or
	// point outside the repository refuses it, before git does anything else in it.
	out, err := runGit(ctx, bin, dir, "config", "--local", "--no-includes", "-z", "--list")
	if err != nil {
		return fmt.Errorf("git config --local: %w", err)
	}
	var banned string
	for _, rec := range strings.Split(string(out), "\x00") {
		key, value, _ := strings.Cut(rec, "\n")
		key = strings.ToLower(strings.TrimSpace(key))
		if key == "" {
			continue
		}
		if banned == "" && bannedConfigKey(key) {
			banned = key
		}
		if key == "remote.origin.url" && urlHasUserinfo(value) {
			a.RemoteURLHasUserinfo = true
		}
	}
	if a.Alternates {
		return errors.New(".git/objects/info/alternates points outside the repository")
	}
	if !hooksOK {
		return errors.New(".git/hooks is not a plain directory")
	}
	if banned != "" {
		return fmt.Errorf("local git config has %s; refusing", banned)
	}
	out, err = runGit(ctx, bin, dir, "rev-parse", "--verify", "HEAD")
	if err != nil {
		return fmt.Errorf("git rev-parse HEAD: %w", err)
	}
	head := strings.TrimSpace(string(out))
	if !isObjectID(head) {
		return errors.New("git rev-parse HEAD: not an object id")
	}
	out, err = runGit(ctx, bin, dir, "status", "--porcelain")
	if err != nil {
		return fmt.Errorf("git status: %w", err)
	}
	dirty := 0
	for _, line := range bytes.Split(out, []byte("\n")) {
		if len(bytes.TrimSpace(line)) > 0 {
			dirty++
		}
	}
	a.Head, a.Dirty = head, dirty
	return nil
}

// urlHasUserinfo reports whether u is an http(s) URL with userinfo before the host
// (https://user[:secret]@host/...). It only answers yes or no; the URL is never kept.
func urlHasUserinfo(u string) bool {
	l := strings.ToLower(strings.TrimSpace(u))
	var rest string
	switch {
	case strings.HasPrefix(l, "https://"):
		rest = l[len("https://"):]
	case strings.HasPrefix(l, "http://"):
		rest = l[len("http://"):]
	default:
		return false
	}
	if i := strings.IndexAny(rest, "/?#"); i >= 0 {
		rest = rest[:i]
	}
	return strings.Contains(rest, "@")
}

// bannedConfigPrefixes and bannedConfigSubstrings refuse a repository whose local git config could
// run a command (filters, fsmonitor, hooks, ssh command, askpass), read another file (include,
// includeIf), move the work tree (core.worktree), or carry or rewrite credentials and URLs. They
// mirror BANNED_CONFIG and the substring check in check_self_contained of the worker mirror's
// mirror_refresh.py (release/worker-mirror), which refuses the same keys when it builds a mirror, so a
// mirror it built passes here; keep the two lists consistent. filter. and core.fsmonitor are added
// here because status, unlike the refresh, would run them. Keys are compared lowercased.
var (
	bannedConfigPrefixes = []string{
		"credential", "url.", "include", "includeif", "core.worktree", "core.hookspath",
		"core.sshcommand", "core.askpass", "http.", "extraheader", // BANNED_CONFIG
		"filter.", "core.fsmonitor",
	}
	bannedConfigSubstrings = []string{"credential", "extraheader", "insteadof"}
)

func bannedConfigKey(key string) bool {
	for _, p := range bannedConfigPrefixes {
		if strings.HasPrefix(key, p) {
			return true
		}
	}
	for _, sub := range bannedConfigSubstrings {
		if strings.Contains(key, sub) {
			return true
		}
	}
	return false
}

// runGit runs git with fixed options only (dir is an absolute path, never an option): no hooks,
// no fsmonitor, no prompt, no optional (index) locks, no search above dir, none of the host's
// GIT_* variables, and no system or global config (a host-wide filter such as git-lfs's clean
// command never runs here).
func runGit(ctx context.Context, bin, dir string, args ...string) ([]byte, error) {
	argv := append([]string{"-c", "core.fsmonitor=false", "-c", "core.hooksPath=/dev/null", "-C", dir}, args...)
	cmd := exec.CommandContext(ctx, bin, argv...)
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "GIT_") {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	cmd.Env = append(cmd.Env, "GIT_TERMINAL_PROMPT=0", "GIT_OPTIONAL_LOCKS=0", "GIT_CEILING_DIRECTORIES="+filepath.Dir(dir),
		"GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=/dev/null")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		if ctx.Err() != nil {
			return nil, errors.New("timed out")
		}
		msg := strings.TrimSpace(strings.SplitN(stderr.String(), "\n", 2)[0])
		if len(msg) > 200 {
			msg = msg[:200]
		}
		if msg == "" {
			return nil, err
		}
		return nil, fmt.Errorf("%v: %s", err, msg)
	}
	return out, nil
}

func isObjectID(s string) bool {
	if len(s) != 40 && len(s) != 64 {
		return false
	}
	for _, c := range s {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}
