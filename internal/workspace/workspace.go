// Package workspace prepares a private, per-session workspace for an agent session.
//
// A workspace lives at <base>/<session> and has a fixed layout: work/ (the agent's cwd,
// writable), scratch/ (TMPDIR and caches), home/ (HOME), runtime/ (private native runtime
// state of the agent CLI, such as CLAUDE_CONFIG_DIR or CODEX_HOME), config/
// (XDG_CONFIG_HOME) and ro/ (read-only resources: boot material, the assignment, guides).
//
// Work is planted from nothing (ModeNew), from a host-local directory (ModePrepared) or from
// a staged upload (ModeStaged, see Store). Copies never follow links out of their source,
// refuse special files and are bounded by Limits.
//
// Protection is file modes only: ro/ is made read-only and the workspace root is made
// non-writable so work/, ro/ and home/ can't be renamed or replaced. An agent runs as the
// same uid and can chmod these back, so the Result reports the protection as not enforced;
// Verify detects changes under ro/ after the fact.
//
// Prepare never deletes anything. A failed Prepare can leave a partial root behind, and a
// later Prepare of the same session then fails with ErrExists.
package workspace

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

// Mode is how a workspace's work/ directory is planted.
type Mode string

const (
	// ModeNew plants an empty work/.
	ModeNew Mode = "new"
	// ModePrepared copies a host-local directory (Request.Source) into work/.
	ModePrepared Mode = "prepared"
	// ModeStaged copies a staged upload (Request.Staging) into work/.
	ModeStaged Mode = "staged"
)

// Sentinel errors. Errors returned by this package wrap one of these with detail.
var (
	// ErrProtectionUnsupported: Request.RequireEnforced was set but no enforcing
	// protection mechanism is available.
	ErrProtectionUnsupported = errors.New("workspace: enforced protection unsupported")
	// ErrExists: the workspace root already exists.
	ErrExists = errors.New("workspace: already exists")
	// ErrInvalid: a bad request, an unsafe source (escaping or absolute symlink, special
	// file, unsafe archive entry) or a source over its limits.
	ErrInvalid = errors.New("workspace: invalid")
	// ErrTooLarge: a source or upload exceeds Limits. It wraps ErrInvalid.
	ErrTooLarge = fmt.Errorf("%w: too large", ErrInvalid)
	// ErrDigest: content does not match its declared or recorded digest.
	ErrDigest = errors.New("workspace: digest mismatch")
	// ErrNotFound: no staged upload has that ref.
	ErrNotFound = errors.New("workspace: not found")
	// ErrConflict: a staged ref is already taken by a different digest.
	ErrConflict = errors.New("workspace: conflict")
)

// Resource is read-only material planted at <Root>/ro/<Name> (boot material, the
// assignment, guides). Exactly one of Source and Staging is set.
type Resource struct {
	Name    string // [a-z0-9][a-z0-9._-]{0,63}
	Source  string // host-local absolute path (file or dir) to copy, or
	Staging string // a staging ref from Store
}

// Request describes the workspace to prepare.
type Request struct {
	Mode    Mode
	Source  string // ModePrepared: host-local absolute dir copied into Work
	Staging string // ModeStaged: staging ref whose tree is copied into Work
	// Exclude holds path.Match globs. An entry of a prepared or staged copy into Work whose
	// slash-separated path relative to the source, or whose base name, matches any of them
	// is skipped entirely (a directory with its subtree). Digests cover only what was
	// planted. Resources are not filtered.
	Exclude   []string
	Resources []Resource // read-only, any mode
	// RequireEnforced fails with ErrProtectionUnsupported, before anything is created, if
	// protection can't be enforced against a same-uid agent. Today it never can.
	RequireEnforced bool
	// Limits bounds everything planted (work and resources together). Zero fields take
	// the defaults.
	Limits Limits
}

// Layout is where a workspace's directories are. Root=<base>/<session>; the others are
// its subdirectories work, scratch, home, runtime, config and ro.
type Layout struct {
	Root     string `json:"root"`
	Work     string `json:"work"`
	Scratch  string `json:"scratch"`
	Home     string `json:"home"`
	Runtime  string `json:"runtime"`
	Config   string `json:"config"`
	ReadOnly string `json:"read_only"`
}

// LayoutFor is the layout of session's workspace under base. It touches nothing.
func LayoutFor(base, session string) Layout {
	root := filepath.Join(base, session)
	return Layout{
		Root:     root,
		Work:     filepath.Join(root, "work"),
		Scratch:  filepath.Join(root, "scratch"),
		Home:     filepath.Join(root, "home"),
		Runtime:  filepath.Join(root, "runtime"),
		Config:   filepath.Join(root, "config"),
		ReadOnly: filepath.Join(root, "ro"),
	}
}

// Protection mechanisms.
const (
	MechanismFileMode = "file-mode"
	MechanismNone     = "none"
)

// Protection reports honestly how the workspace's fixed parts are protected.
type Protection struct {
	Mechanism string   `json:"mechanism"` // "file-mode" | "none"
	Enforced  bool     `json:"enforced"`  // true only if a same-uid agent cannot undo it; file modes are NOT enforced
	Paths     []string `json:"paths"`     // protected paths relative to Root
	Note      string   `json:"note,omitempty"`
}

// Result is a prepared workspace. It is persisted at <Root>/workspace.json.
type Result struct {
	Layout
	Mode Mode `json:"mode"`
	// SourceDigest is the canonical tree digest of work/ as planted; "" when nothing was
	// planted.
	SourceDigest string `json:"source_digest,omitempty"`
	// ResourcesDigest is the canonical tree digest of ro/ as planted; "" when empty.
	ResourcesDigest string `json:"resources_digest,omitempty"`
	// Revision is the git HEAD commit of a prepared source that is a git checkout.
	Revision   string     `json:"revision,omitempty"`
	Protection Protection `json:"protection"`
	// Files and Bytes count the regular files planted, work and resources together.
	Files int   `json:"files"`
	Bytes int64 `json:"bytes"`
}

const (
	resultFile   = "workspace.json"
	manifestFile = "resources.manifest"
)

var (
	sessionRe  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
	resourceRe = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)
)

const protectionNote = "file modes only: the agent runs as the same uid and can chmod them back; " +
	"Verify detects changes under ro/ after the fact"

// Prepare creates session's workspace under base and plants it as req says.
//
// The root is created 0700 with subdirectories 0700; ro/ ends 0555 with files 0444, and
// after workspace.json is written the root is made 0500 so its entries can't be renamed or
// replaced. An existing root is ErrExists. Prepare never deletes anything.
func Prepare(base, session string, req Request, st *Store) (Result, error) {
	if req.RequireEnforced {
		return Result{}, fmt.Errorf("%w: the only mechanism available is file modes, which a same-uid agent can undo",
			ErrProtectionUnsupported)
	}
	plan, err := plan(base, session, req, st)
	if err != nil {
		return Result{}, err
	}
	l := LayoutFor(base, session)
	if err := os.MkdirAll(base, 0o700); err != nil {
		return Result{}, fmt.Errorf("workspace: base: %w", err)
	}
	if err := os.Mkdir(l.Root, 0o700); err != nil {
		if errors.Is(err, os.ErrExist) {
			return Result{}, fmt.Errorf("%w: %s", ErrExists, l.Root)
		}
		return Result{}, fmt.Errorf("workspace: %w", err)
	}
	for _, d := range []string{
		l.Work, l.Scratch, l.Home, l.Runtime, l.Config, l.ReadOnly,
		filepath.Join(l.Scratch, "tmp"), filepath.Join(l.Scratch, "cache"),
		filepath.Join(l.Home, ".local"), filepath.Join(l.Home, ".local", "share"), filepath.Join(l.Home, ".local", "state"),
	} {
		if err := os.Mkdir(d, 0o700); err != nil {
			return Result{}, fmt.Errorf("workspace: %w", err)
		}
	}

	res := Result{Layout: l, Mode: req.Mode}
	b := &budget{lim: req.Limits.withDefaults()}

	// Work.
	if plan.work != "" {
		if req.Mode == ModePrepared {
			res.Revision = gitRevision(plan.work)
		}
		c := copier{label: plan.workLabel, budget: b, exclude: plan.exclude, fileMode: workFileMode, dirMode: workDirMode}
		if err := c.copyDir(plan.work, l.Work); err != nil {
			return Result{}, err
		}
		if err := validateLinks(l.Work, plan.workLabel); err != nil {
			return Result{}, err
		}
		d, err := TreeDigest(l.Work)
		if err != nil {
			return Result{}, err
		}
		if plan.workWant != nil && d != *plan.workWant {
			return Result{}, fmt.Errorf("%w: %s: planted tree %s, staged tree %s", ErrDigest, plan.workLabel, d, *plan.workWant)
		}
		res.SourceDigest = d
	}

	// Resources.
	for _, r := range plan.resources {
		dst := filepath.Join(l.ReadOnly, r.name)
		c := copier{label: "resource " + r.name, budget: b, fileMode: roStageFileMode, dirMode: roStageDirMode}
		if err := c.copyPath(r.src, dst); err != nil {
			return Result{}, err
		}
		if err := validateLinks(dst, "resource "+r.name); err != nil {
			return Result{}, err
		}
		if r.want != nil {
			d, err := TreeDigest(dst)
			if err != nil {
				return Result{}, err
			}
			if d != *r.want {
				return Result{}, fmt.Errorf("%w: resource %s: planted tree %s, staged tree %s", ErrDigest, r.name, d, *r.want)
			}
		}
	}
	if err := sealTree(l.ReadOnly, func(os.FileMode) os.FileMode { return 0o444 }); err != nil {
		return Result{}, err
	}
	man, err := manifest(l.ReadOnly)
	if err != nil {
		return Result{}, err
	}
	res.ResourcesDigest = digestOf(man)
	res.Files, res.Bytes = b.files, b.bytes
	res.Protection = Protection{
		Mechanism: MechanismFileMode,
		Enforced:  false,
		Paths:     []string{".", "ro"},
		Note:      protectionNote,
	}

	if err := writeNew(filepath.Join(l.Root, manifestFile), encodeManifest(man), 0o400); err != nil {
		return Result{}, err
	}
	js, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		return Result{}, fmt.Errorf("workspace: %w", err)
	}
	if err := writeNew(filepath.Join(l.Root, resultFile), append(js, '\n'), 0o600); err != nil {
		return Result{}, err
	}
	if err := os.Chmod(l.Root, 0o500); err != nil {
		return Result{}, fmt.Errorf("workspace: %w", err)
	}
	return res, nil
}

type plannedResource struct {
	name string
	src  string
	want *string // tree digest the planted copy must have (staged resources)
}

type planned struct {
	work      string // resolved source dir for work/, "" for ModeNew
	workLabel string
	workWant  *string
	exclude   []string
	resources []plannedResource
}

// plan validates req and resolves its sources without creating anything.
func plan(base, session string, req Request, st *Store) (planned, error) {
	var p planned
	if !filepath.IsAbs(base) {
		return p, fmt.Errorf("%w: base %q is not absolute", ErrInvalid, base)
	}
	if !sessionRe.MatchString(session) {
		return p, fmt.Errorf("%w: session %q", ErrInvalid, session)
	}
	for _, g := range req.Exclude {
		if g == "" {
			return p, fmt.Errorf("%w: empty exclude pattern", ErrInvalid)
		}
		if _, err := path.Match(g, ""); err != nil {
			return p, fmt.Errorf("%w: exclude pattern %q: %v", ErrInvalid, g, err)
		}
	}
	p.exclude = slices.Clone(req.Exclude)
	switch req.Mode {
	case ModeNew:
		if req.Source != "" || req.Staging != "" {
			return p, fmt.Errorf("%w: mode new takes no source or staging", ErrInvalid)
		}
	case ModePrepared:
		if req.Staging != "" {
			return p, fmt.Errorf("%w: mode prepared takes no staging ref", ErrInvalid)
		}
		dir, err := resolveSource(req.Source)
		if err != nil {
			return p, err
		}
		if fi, err := os.Lstat(dir); err != nil || !fi.IsDir() {
			return p, fmt.Errorf("%w: source %s is not a directory", ErrInvalid, req.Source)
		}
		p.work, p.workLabel = dir, "source "+req.Source
	case ModeStaged:
		if req.Source != "" {
			return p, fmt.Errorf("%w: mode staged takes no source", ErrInvalid)
		}
		if st == nil {
			return p, fmt.Errorf("%w: mode staged needs a store", ErrInvalid)
		}
		s, dir, err := st.Get(req.Staging)
		if err != nil {
			return p, err
		}
		p.work, p.workLabel = dir, "staging "+s.Ref
		if len(p.exclude) == 0 {
			want := s.TreeDigest
			p.workWant = &want
		}
	default:
		return p, fmt.Errorf("%w: mode %q", ErrInvalid, req.Mode)
	}
	seen := map[string]bool{}
	for _, r := range req.Resources {
		if !resourceRe.MatchString(r.Name) {
			return p, fmt.Errorf("%w: resource name %q", ErrInvalid, r.Name)
		}
		if seen[r.Name] {
			return p, fmt.Errorf("%w: resource %q given twice", ErrInvalid, r.Name)
		}
		seen[r.Name] = true
		switch {
		case r.Source != "" && r.Staging == "":
			src, err := resolveSource(r.Source)
			if err != nil {
				return p, err
			}
			p.resources = append(p.resources, plannedResource{name: r.Name, src: src})
		case r.Staging != "" && r.Source == "":
			if st == nil {
				return p, fmt.Errorf("%w: resource %s: a staged resource needs a store", ErrInvalid, r.Name)
			}
			s, dir, err := st.Get(r.Staging)
			if err != nil {
				return p, fmt.Errorf("resource %s: %w", r.Name, err)
			}
			want := s.TreeDigest
			p.resources = append(p.resources, plannedResource{name: r.Name, src: dir, want: &want})
		default:
			return p, fmt.Errorf("%w: resource %s needs exactly one of source and staging", ErrInvalid, r.Name)
		}
	}
	return p, nil
}

// resolveSource resolves a host-local absolute source path. Links in the path to the source
// are followed; links inside the source never are.
func resolveSource(src string) (string, error) {
	if !filepath.IsAbs(src) {
		return "", fmt.Errorf("%w: source %q is not absolute", ErrInvalid, src)
	}
	dir, err := filepath.EvalSymlinks(src)
	if err != nil {
		return "", fmt.Errorf("%w: source %s: %v", ErrInvalid, src, err)
	}
	return dir, nil
}

func workFileMode(m os.FileMode) os.FileMode { return m.Perm() | 0o600 }
func workDirMode(m os.FileMode) os.FileMode  { return m.Perm() | 0o700 }

// Resources are copied owner-writable (keeping execute bits until the digest check of a
// staged resource) and sealed read-only once all are planted.
func roStageFileMode(m os.FileMode) os.FileMode { return m.Perm()&0o111 | 0o600 }
func roStageDirMode(os.FileMode) os.FileMode    { return 0o700 }

// writeNew writes a file that must not exist yet.
func writeNew(name string, data []byte, perm os.FileMode) error {
	f, err := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
	if err != nil {
		return fmt.Errorf("workspace: %w", err)
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return fmt.Errorf("workspace: %w", err)
	}
	if err := f.Chmod(perm); err != nil {
		f.Close()
		return fmt.Errorf("workspace: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("workspace: %w", err)
	}
	return nil
}

// Load reads back the Result that Prepare persisted for session under base.
func Load(base, session string) (Result, error) {
	if !sessionRe.MatchString(session) {
		return Result{}, fmt.Errorf("%w: session %q", ErrInvalid, session)
	}
	l := LayoutFor(base, session)
	data, err := os.ReadFile(filepath.Join(l.Root, resultFile))
	if err != nil {
		return Result{}, fmt.Errorf("workspace: %w", err)
	}
	var r Result
	if err := json.Unmarshal(data, &r); err != nil {
		return Result{}, fmt.Errorf("workspace: %s: %w", resultFile, err)
	}
	if r.Layout != l {
		return Result{}, fmt.Errorf("%w: %s records a different layout (root %s)", ErrInvalid, resultFile, r.Root)
	}
	return r, nil
}

// Env is base with the workspace's environment set: HOME, TMPDIR, XDG_CONFIG_HOME,
// XDG_CACHE_HOME, XDG_DATA_HOME and XDG_STATE_HOME under the layout, TETHER_WORKSPACE=<Work>
// and TETHER_RESOURCES=<ReadOnly>. Existing values of those names are replaced.
func (r Result) Env(base []string) []string {
	set := [][2]string{
		{"HOME", r.Home},
		{"TMPDIR", filepath.Join(r.Scratch, "tmp")},
		{"XDG_CONFIG_HOME", r.Config},
		{"XDG_CACHE_HOME", filepath.Join(r.Scratch, "cache")},
		{"XDG_DATA_HOME", filepath.Join(r.Home, ".local", "share")},
		{"XDG_STATE_HOME", filepath.Join(r.Home, ".local", "state")},
		{"TETHER_WORKSPACE", r.Work},
		{"TETHER_RESOURCES", r.ReadOnly},
	}
	ours := make(map[string]bool, len(set))
	for _, kv := range set {
		ours[kv[0]] = true
	}
	out := make([]string, 0, len(base)+len(set))
	for _, kv := range base {
		k, _, _ := strings.Cut(kv, "=")
		if !ours[k] {
			out = append(out, kv)
		}
	}
	for _, kv := range set {
		out = append(out, kv[0]+"="+kv[1])
	}
	return out
}

// RuntimeEnv is the environment that points an adapter's agent CLI at private native
// runtime state under <Runtime>/<adapter>:
//
//	claude -> CLAUDE_CONFIG_DIR
//	codex  -> CODEX_HOME
//
// gemini and agy get nothing: no state-directory variable could be confirmed for them, so
// they keep their state under HOME, which Env already makes private. Unknown adapters get an
// empty map. RuntimeEnv touches nothing; EnsureRuntime creates the directory.
func RuntimeEnv(adapter string, l Layout) map[string]string {
	dir := filepath.Join(l.Runtime, adapter)
	switch adapter {
	case "claude":
		return map[string]string{"CLAUDE_CONFIG_DIR": dir}
	case "codex":
		return map[string]string{"CODEX_HOME": dir}
	default:
		return map[string]string{}
	}
}

// Report is the outcome of Verify.
type Report struct {
	Intact bool `json:"intact"`
	// Changed lists paths relative to ro/ that were added, removed or modified.
	Changed []string `json:"changed,omitempty"`
	// Digest is the current tree digest of ro/.
	Digest string `json:"digest,omitempty"`
}

// Verify recomputes the digest of ro/ and compares it with the one recorded at Prepare.
func Verify(r Result) (Report, error) {
	cur, err := manifest(r.ReadOnly)
	if err != nil {
		return Report{}, err
	}
	rep := Report{Digest: digestOf(cur)}
	rep.Intact = rep.Digest == r.ResourcesDigest
	if rep.Intact {
		return rep, nil
	}
	data, err := os.ReadFile(filepath.Join(r.Root, manifestFile))
	if err != nil {
		return rep, fmt.Errorf("workspace: %w", err)
	}
	if digestBytes(data) != r.ResourcesDigest && !(len(data) == 0 && r.ResourcesDigest == "") {
		return rep, fmt.Errorf("%w: %s does not match the recorded resources digest", ErrDigest, manifestFile)
	}
	old, err := decodeManifest(data)
	if err != nil {
		return rep, err
	}
	rep.Changed = diffManifests(old, cur)
	return rep, nil
}

// Remove deletes a session's workspace: the explicit end of its retention (an owner purge). It
// restores owner write permission on directories it walks (Root is 0500 by design) and never
// follows a link out of the tree.
func Remove(base, session string) error {
	root := LayoutFor(base, session).Root
	cleanBase := filepath.Clean(base)
	if rel, err := filepath.Rel(cleanBase, root); err != nil || rel == "." || strings.HasPrefix(rel, "..") || strings.ContainsRune(rel, filepath.Separator) {
		return fmt.Errorf("%w: workspace %q is not directly under %q", ErrInvalid, root, cleanBase)
	}
	if _, err := os.Lstat(root); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	_ = filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err == nil && d.IsDir() {
			_ = os.Chmod(p, 0o700)
		}
		return nil
	})
	return os.RemoveAll(root)
}
