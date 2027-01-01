package workerruntime

import (
	"archive/tar"
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// DefaultGCArchiveDir is where workspace-gc writes <YYYYMMDD>/<workspace>.tar.zst archives.
const DefaultGCArchiveDir = "/srv/data/backups/archives/workers-gc"

// gcTool marks manifests this tool wrote; retention only ever touches directories whose manifest carries it.
const gcTool = "tether-worker workspace-gc"

// WorkspaceGCOptions configures one archive-then-delete pass over a workspace root.
type WorkspaceGCOptions struct {
	Root       string        // workspace_root; every directory directly below it is one workspace
	ArchiveDir string        // default DefaultGCArchiveDir; must not be inside Root
	HostsDir   string        // tether-worker hosts dir, used to find live sessions ("" = none)
	MinIdle    time.Duration // idle = newest mtime anywhere in the tree is older than this
	KeepDays   int           // archive retention; <=0 means 90
	Apply      bool          // false = report only, nothing is written or removed
	Now        time.Time     // zero = time.Now()
}

// GCResult is the decision for one workspace.
type GCResult struct {
	Workspace    string
	Path         string
	IdleDays     int
	Action       string // "delete" (report), "deleted", "skip"
	Bytes        int64  // regular-file bytes that go into the archive
	ExcludedB    int64  // bytes of regenerable caches left out
	ArchiveBytes int64  // size of the verified .tar.zst (apply only)
	Archive      string // archive path (planned in report mode)
	Reason       string // skip reason, or a note
}

// GCExclusion is one regenerable cache left out of an archive.
type GCExclusion struct {
	Path    string `json:"path"` // relative to the workspace
	Reason  string `json:"reason"`
	Bytes   int64  `json:"bytes"`
	Entries int    `json:"entries"`
}

// GCArchiveRecord is one manifest entry.
type GCArchiveRecord struct {
	Workspace    string        `json:"workspace"`
	Archive      string        `json:"archive"`
	SourceBytes  int64         `json:"source_bytes"`
	ArchiveBytes int64         `json:"archive_bytes"`
	TarEntries   int           `json:"tar_entries"`
	Newest       time.Time     `json:"newest_mtime"`
	Excluded     []GCExclusion `json:"excluded"`
	Skipped      []string      `json:"skipped_special,omitempty"`
	Verified     bool          `json:"verified"`
	Deleted      bool          `json:"deleted"`
}

// GCRunRecord is one run inside manifest.json.
type GCRunRecord struct {
	Started  time.Time         `json:"started"`
	Finished time.Time         `json:"finished"`
	Root     string            `json:"root"`
	IdleDays int               `json:"idle_days"`
	Archives []GCArchiveRecord `json:"archives"`
	Skipped  map[string]string `json:"skipped,omitempty"`
	Expired  []string          `json:"expired_dirs,omitempty"`
}

// GCManifest is <archive-dir>/<date>/manifest.json; a date directory may hold several runs.
type GCManifest struct {
	Tool string        `json:"tool"`
	Runs []GCRunRecord `json:"runs"`
}

// Test seams.
var (
	gcArchiveHook func(partial string) // called after the archive is written, before it is verified
	gcDeleteHook  func(ws string)      // called after verification, before the final re-check
)

// WorkspaceGC archives every idle workspace whole and then deletes it.
//
// A workspace is idle when the newest mtime of anything in its tree (the directory itself, .git, caches,
// symlinks, all of it) is older than MinIdle, no live shim-host session belongs to it and no process has a
// working directory inside it. Idle workspaces are written to <ArchiveDir>/<YYYYMMDD>/<workspace>.tar.zst:
// everything (.git, ignored and untracked files, rebase/merge/stash state, .scratch), except regenerable
// caches (node_modules, the Go module and build caches, directories named .cache), which are listed with
// their bytes in the date directory's manifest.json. The archive is verified (zstd -t, and the tar entry
// count must equal the entries walked minus those excluded) and the tree must be unchanged before the
// workspace is deleted. Anything that fails leaves the workspace in place. Report-only unless Apply.
// Apply also expires archive date directories older than KeepDays that this tool wrote.
func WorkspaceGC(ctx context.Context, opts WorkspaceGCOptions) ([]GCResult, error) {
	if opts.Root == "" || !filepath.IsAbs(opts.Root) {
		return nil, fmt.Errorf("workspace gc: root must be an absolute path")
	}
	if opts.MinIdle < 0 {
		return nil, fmt.Errorf("workspace gc: idle threshold must not be negative")
	}
	if opts.ArchiveDir == "" {
		opts.ArchiveDir = DefaultGCArchiveDir
	}
	if opts.KeepDays <= 0 {
		opts.KeepDays = 90
	}
	if opts.Now.IsZero() {
		opts.Now = time.Now()
	}
	canon, err := filepath.EvalSymlinks(opts.Root)
	if err != nil {
		return nil, fmt.Errorf("workspace gc: cannot resolve root: %w", err)
	}
	opts.Root = canon
	opts.ArchiveDir, err = filepath.Abs(opts.ArchiveDir)
	if err != nil {
		return nil, err
	}
	if resolved, err := evalExisting(opts.ArchiveDir); err == nil && within(opts.Root, resolved) {
		return nil, fmt.Errorf("workspace gc: archive dir %s is inside the workspace root", opts.ArchiveDir)
	}
	if opts.Apply {
		if _, err := exec.LookPath("zstd"); err != nil {
			return nil, fmt.Errorf("workspace gc: zstd is required: %w", err)
		}
		unlock, err := lockArchiveDir(opts.ArchiveDir)
		if err != nil {
			return nil, err
		}
		defer unlock()
	}
	wss, err := os.ReadDir(opts.Root)
	if err != nil {
		return nil, err
	}
	sort.Slice(wss, func(i, j int) bool { return wss[i].Name() < wss[j].Name() })

	day := opts.Now.UTC().Format("20060102")
	dayDir := filepath.Join(opts.ArchiveDir, day)
	run := GCRunRecord{Started: opts.Now.UTC(), Root: opts.Root, IdleDays: int(opts.MinIdle / (24 * time.Hour)), Skipped: map[string]string{}}
	busy, err := processCwds()
	if err != nil {
		return nil, fmt.Errorf("workspace gc: cannot scan processes, refusing to continue: %w", err)
	}
	live := liveWorkspaces(opts.HostsDir)
	var results []GCResult
	mf := &manifestWriter{dir: dayDir, run: &run, apply: opts.Apply}

	for _, e := range wss {
		if ctx.Err() != nil {
			return results, ctx.Err()
		}
		if !e.IsDir() { // symlinks and files are never followed or removed
			continue
		}
		ws := filepath.Join(opts.Root, e.Name())
		res := GCResult{Workspace: e.Name(), Path: ws, Action: "skip"}
		res.Archive = filepath.Join(dayDir, e.Name()+".tar.zst")
		snap, werr := walkWorkspace(ws)
		if werr != nil {
			res.Reason = "walk failed: " + werr.Error()
			results = append(results, res)
			run.Skipped[e.Name()] = res.Reason
			continue
		}
		res.Bytes, res.ExcludedB = snap.bytes, snap.excludedBytes()
		idle := opts.Now.Sub(snap.newest)
		res.IdleDays = int(idle / (24 * time.Hour))
		switch {
		case idle <= opts.MinIdle:
			res.Reason = fmt.Sprintf("active: newest change %dd %dh ago (idle threshold %dd)", int(idle/(24*time.Hour)), int(idle%(24*time.Hour)/time.Hour), int(opts.MinIdle/(24*time.Hour)))
		case hasLive(live, ws, e.Name()):
			res.Reason = "live tether-worker session"
		case inBusy(busy, ws):
			res.Reason = "process with a working directory inside"
		}
		if res.Reason != "" {
			results = append(results, res)
			run.Skipped[e.Name()] = res.Reason
			continue
		}
		if !opts.Apply {
			res.Action = "delete"
			results = append(results, res)
			continue
		}
		rec, reason := archiveAndDelete(ctx, ws, e.Name(), res.Archive, snap, opts, mf)
		res.Archive, res.ArchiveBytes = rec.Archive, rec.ArchiveBytes
		if reason != "" {
			res.Reason = reason
			run.Skipped[e.Name()] = reason
			results = append(results, res)
			continue
		}
		res.Action = "deleted"
		results = append(results, res)
	}
	if opts.Apply {
		run.Expired = expireArchives(opts)
		if len(run.Archives) > 0 || len(run.Expired) > 0 || len(run.Skipped) > 0 {
			run.Finished = time.Now().UTC()
			if err := mf.save(); err != nil {
				return results, err
			}
		}
	}
	return results, nil
}

// archiveAndDelete runs archive -> verify -> re-check -> delete for one workspace. A non-empty reason means
// the workspace was kept.
func archiveAndDelete(ctx context.Context, ws, name, final string, snap *wsSnapshot, opts WorkspaceGCOptions, mf *manifestWriter) (GCArchiveRecord, string) {
	rec := GCArchiveRecord{Workspace: name, Archive: final, SourceBytes: snap.bytes, Newest: snap.newest.UTC(), Excluded: snap.exclusions, Skipped: snap.special}
	if rec.Excluded == nil {
		rec.Excluded = []GCExclusion{}
	}
	if err := os.MkdirAll(filepath.Dir(final), 0o700); err != nil {
		return rec, "archive dir: " + err.Error()
	}
	partial := final + ".partial"
	_ = os.Remove(partial)
	fail := func(reason string) (GCArchiveRecord, string) {
		_ = os.Remove(partial)
		return rec, reason
	}
	if err := writeArchive(ctx, ws, name, partial, snap); err != nil {
		return fail("archive failed: " + err.Error())
	}
	if gcArchiveHook != nil {
		gcArchiveHook(partial)
	}
	entries, err := verifyArchive(ctx, partial)
	if err != nil {
		return fail("archive verification failed: " + err.Error())
	}
	rec.TarEntries = entries
	// The workspace may have changed while it was being archived: walk it again and require the same newest
	// mtime and an entry count that matches the archive exactly (walked minus excluded).
	if gcDeleteHook != nil {
		gcDeleteHook(ws)
	}
	again, err := walkWorkspace(ws)
	if err != nil {
		return fail("re-walk failed: " + err.Error())
	}
	if want := again.total - again.excludedEntries() - len(again.special); want != entries {
		return fail(fmt.Sprintf("archive has %d entries, workspace walk expects %d", entries, want))
	}
	if entries != len(snap.include) {
		return fail(fmt.Sprintf("archive has %d entries, %d were written", entries, len(snap.include)))
	}
	if !again.newest.Equal(snap.newest) || !sameEntries(snap, again) {
		return fail("workspace changed while it was being archived")
	}
	busy, perr := processCwds()
	if perr != nil || hasLive(liveWorkspaces(opts.HostsDir), ws, name) || inBusy(busy, ws) {
		return fail("workspace became live while it was being archived")
	}
	// Publish without replacing anything: a link fails if the name exists, so an earlier archive (same
	// workspace name, same day) is never overwritten; take the next free name instead.
	base := strings.TrimSuffix(final, ".tar.zst")
	published := false
	for i := 0; i < 1000 && !published; i++ {
		cand := final
		if i == 1 {
			cand = base + "-" + opts.Now.UTC().Format("150405") + ".tar.zst"
		} else if i > 1 {
			cand = fmt.Sprintf("%s-%s-%d.tar.zst", base, opts.Now.UTC().Format("150405"), i)
		}
		switch err := os.Link(partial, cand); {
		case err == nil:
			final, published = cand, true
		case !errors.Is(err, fs.ErrExist):
			return fail("publish: " + err.Error())
		}
	}
	if !published {
		return fail("publish: no free archive name")
	}
	rec.Archive = final
	_ = os.Remove(partial)
	if st, err := os.Stat(final); err == nil {
		rec.ArchiveBytes = st.Size()
	}
	rec.Verified = true
	mf.add(rec) // the record exists before anything is deleted
	if err := mf.save(); err != nil {
		return rec, "manifest: " + err.Error() // archive is kept, workspace is kept
	}
	if err := removeTree(ws); err != nil {
		return rec, "archived, but remove failed: " + err.Error()
	}
	mf.markDeleted(name)
	_ = mf.save()
	rec.Deleted = true
	return rec, ""
}

// ---- walking ----------------------------------------------------------------------------------------

type gcEntry struct {
	rel  string // path relative to the workspace ("." for the root)
	info fs.FileInfo
}

type wsSnapshot struct {
	include    []gcEntry
	exclusions []GCExclusion
	special    []string // sockets: not archivable, not data
	total      int      // every entry walked (root included), excluded ones too
	bytes      int64    // regular-file bytes included
	newest     time.Time
}

func (s *wsSnapshot) excludedBytes() (n int64) {
	for _, e := range s.exclusions {
		n += e.Bytes
	}
	return
}

func (s *wsSnapshot) excludedEntries() (n int) {
	for _, e := range s.exclusions {
		n += e.Entries
	}
	return
}

// excludeReason says why a directory is a regenerable cache ("" = keep it). Only positively identified
// caches are excluded: node_modules and .cache by name (the brief's rule), the Go build cache only when it
// carries GOCACHE's own README, the Go module cache only when it has the module-download layout
// (pkg/mod/cache/download), and the configured GOMODCACHE/GOCACHE roots. Anything ambiguous is archived, and
// a directory that is itself a checkout (has .git) is never excluded.
func excludeReason(path string, d fs.DirEntry) string {
	for _, env := range []string{"GOMODCACHE", "GOCACHE"} {
		if v := os.Getenv(env); v != "" && filepath.Clean(v) == path {
			return env
		}
	}
	if _, err := os.Lstat(filepath.Join(path, ".git")); err == nil {
		return ""
	}
	switch d.Name() {
	case "node_modules":
		return "node_modules"
	case ".cache":
		return ".cache"
	case "go-build":
		if isGoBuildCache(path) {
			return "Go build cache (GOCACHE)"
		}
	case "mod":
		if filepath.Base(filepath.Dir(path)) == "pkg" {
			if st, err := os.Stat(filepath.Join(path, "cache", "download")); err == nil && st.IsDir() {
				return "Go module cache (GOMODCACHE)"
			}
		}
	}
	return ""
}

// isGoBuildCache recognizes a GOCACHE by the README the go command writes into it.
func isGoBuildCache(dir string) bool {
	f, err := os.Open(filepath.Join(dir, "README")) //nolint:gosec // G304: path under the workspace being scanned
	if err != nil {
		return false
	}
	defer f.Close()
	buf := make([]byte, 128)
	n, _ := io.ReadFull(f, buf)
	return strings.HasPrefix(string(buf[:n]), "This directory holds cached build artifacts from the Go build system")
}

// walkWorkspace lists every entry below ws once, applying the exclusions. Any error fails closed.
func walkWorkspace(ws string) (*wsSnapshot, error) {
	s := &wsSnapshot{}
	var cur *GCExclusion
	err := filepath.WalkDir(ws, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		s.total++
		if info.ModTime().After(s.newest) {
			s.newest = info.ModTime()
		}
		rel, _ := filepath.Rel(ws, path)
		if cur != nil && (rel == cur.Path || strings.HasPrefix(rel, cur.Path+string(filepath.Separator))) {
			cur.Entries++
			if info.Mode().IsRegular() {
				cur.Bytes += info.Size()
			}
			return nil
		}
		cur = nil
		if d.IsDir() && path != ws && !inGit(rel) { // never exclude inside .git: refs/reflogs can live under such names
			if why := excludeReason(path, d); why != "" {
				s.exclusions = append(s.exclusions, GCExclusion{Path: rel, Reason: why, Entries: 1})
				cur = &s.exclusions[len(s.exclusions)-1]
				return nil
			}
		}
		if info.Mode()&fs.ModeSocket != 0 {
			s.special = append(s.special, rel)
			return nil
		}
		if info.Mode().IsRegular() {
			s.bytes += info.Size()
		}
		s.include = append(s.include, gcEntry{rel: rel, info: info})
		return nil
	})
	if err != nil {
		return nil, err
	}
	if s.newest.IsZero() {
		return nil, errors.New("no entries")
	}
	return s, nil
}

// ---- archive ----------------------------------------------------------------------------------------

func writeArchive(ctx context.Context, ws, name, out string, snap *wsSnapshot) (retErr error) {
	f, err := os.OpenFile(out, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600) //nolint:gosec // G304: archive path is built by this tool
	if err != nil {
		return err
	}
	defer func() {
		if cerr := f.Close(); cerr != nil && retErr == nil {
			retErr = cerr
		}
	}()
	cmd := exec.CommandContext(ctx, "zstd", "-q", "-T0", "-c")
	cmd.Stdout = f
	var stderr strings.Builder
	cmd.Stderr = &stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	bw := bufio.NewWriterSize(in, 1<<20)
	werr := writeTar(tar.NewWriter(bw), ws, name, snap, bw)
	_ = in.Close()
	if cerr := cmd.Wait(); cerr != nil && werr == nil {
		werr = fmt.Errorf("zstd: %w: %s", cerr, strings.TrimSpace(stderr.String()))
	}
	if werr != nil {
		return werr
	}
	return f.Sync()
}

func writeTar(tw *tar.Writer, ws, name string, snap *wsSnapshot, bw *bufio.Writer) error {
	for _, e := range snap.include {
		full := ws
		arc := name
		if e.rel != "." {
			full = filepath.Join(ws, e.rel)
			arc = name + "/" + filepath.ToSlash(e.rel)
		}
		link := ""
		if e.info.Mode()&fs.ModeSymlink != 0 {
			l, err := os.Readlink(full)
			if err != nil {
				return err
			}
			link = l
		}
		hdr, err := tar.FileInfoHeader(e.info, link)
		if err != nil {
			return fmt.Errorf("%s: %w", e.rel, err)
		}
		hdr.Name = arc
		if e.info.IsDir() {
			hdr.Name += "/"
		}
		hdr.Format = tar.FormatPAX
		hdr.Uname, hdr.Gname = "", ""
		if err := tw.WriteHeader(hdr); err != nil {
			return fmt.Errorf("%s: %w", e.rel, err)
		}
		if e.info.Mode().IsRegular() {
			src, err := os.Open(full) //nolint:gosec // G304: path comes from walking the workspace being archived
			if err != nil {
				return err
			}
			_, cerr := io.Copy(tw, src) // a size change mid-read makes tar fail: the workspace is kept
			src.Close()
			if cerr != nil {
				return fmt.Errorf("%s: %w", e.rel, cerr)
			}
		}
	}
	if err := tw.Close(); err != nil {
		return err
	}
	return bw.Flush()
}

// verifyArchive runs `zstd -t` and then reads the whole decompressed tar, returning the number of entries.
func verifyArchive(ctx context.Context, path string) (int, error) {
	if out, err := exec.CommandContext(ctx, "zstd", "-t", "-q", path).CombinedOutput(); err != nil { //nolint:gosec // G204: fixed binary, path is an archive this tool wrote
		return 0, fmt.Errorf("zstd -t: %w: %s", err, strings.TrimSpace(string(out)))
	}
	cmd := exec.CommandContext(ctx, "zstd", "-dc", "-q", path) //nolint:gosec // G204: fixed binary, path is an archive this tool wrote
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		return 0, err
	}
	if err := cmd.Start(); err != nil {
		return 0, err
	}
	n := 0
	tr := tar.NewReader(bufio.NewReaderSize(pipe, 1<<20))
	var rerr error
	for {
		_, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			rerr = err
			break
		}
		n++
	}
	_, _ = io.Copy(io.Discard, pipe)
	if err := cmd.Wait(); err != nil && rerr == nil {
		rerr = err
	}
	return n, rerr
}

// ---- manifest ---------------------------------------------------------------------------------------

type manifestWriter struct {
	dir   string
	run   *GCRunRecord
	apply bool
}

func (m *manifestWriter) add(r GCArchiveRecord) { m.run.Archives = append(m.run.Archives, r) }

func (m *manifestWriter) markDeleted(name string) {
	for i := range m.run.Archives {
		if m.run.Archives[i].Workspace == name {
			m.run.Archives[i].Deleted = true
		}
	}
}

// save rewrites manifest.json with every earlier run on this date plus the current one.
func (m *manifestWriter) save() error {
	if err := os.MkdirAll(m.dir, 0o700); err != nil {
		return err
	}
	path := filepath.Join(m.dir, "manifest.json")
	mf := GCManifest{Tool: gcTool}
	if b, err := os.ReadFile(path); err == nil { //nolint:gosec // G304: manifest inside the archive dir
		var old GCManifest
		if json.Unmarshal(b, &old) == nil && old.Tool == gcTool {
			for _, r := range old.Runs {
				if !r.Started.Equal(m.run.Started) {
					mf.Runs = append(mf.Runs, r)
				}
			}
		}
	}
	mf.Runs = append(mf.Runs, *m.run)
	b, err := json.MarshalIndent(mf, "", " ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// expireArchives removes <ArchiveDir>/<YYYYMMDD> directories older than KeepDays that this tool created
// (their manifest says so) and only the files that manifest records (plus its own report files).
func expireArchives(opts WorkspaceGCOptions) []string {
	ents, err := os.ReadDir(opts.ArchiveDir)
	if err != nil {
		return nil
	}
	// "older than KeepDays": the directory's UTC date must be strictly before the UTC date KeepDays ago (day
	// KeepDays survives, day KeepDays+1 expires), and no run recorded in it may be newer than KeepDays*24h.
	now := opts.Now.UTC()
	cutoff := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC).AddDate(0, 0, -opts.KeepDays)
	newestOK := now.Add(-time.Duration(opts.KeepDays) * 24 * time.Hour)
	var gone []string
	for _, e := range ents {
		if !e.IsDir() || e.Type()&fs.ModeSymlink != 0 {
			continue
		}
		d, err := time.Parse("20060102", e.Name())
		if err != nil || !d.Before(cutoff) {
			continue
		}
		dir := filepath.Join(opts.ArchiveDir, e.Name())
		b, err := os.ReadFile(filepath.Join(dir, "manifest.json")) //nolint:gosec // G304: manifest inside the archive dir
		var mf GCManifest
		if err != nil || json.Unmarshal(b, &mf) != nil || mf.Tool != gcTool {
			continue
		}
		recent := false
		for _, r := range mf.Runs {
			if r.Started.After(newestOK) || r.Finished.After(newestOK) {
				recent = true
			}
		}
		if recent {
			continue
		}
		for _, r := range mf.Runs {
			for _, a := range r.Archives {
				if filepath.Dir(a.Archive) == dir && strings.HasSuffix(a.Archive, ".tar.zst") {
					_ = os.Remove(a.Archive)
				}
			}
		}
		if rep, _ := filepath.Glob(filepath.Join(dir, "*.txt")); len(rep) > 0 {
			for _, r := range rep {
				if b := filepath.Base(r); strings.HasPrefix(b, "report-") || strings.HasPrefix(b, "apply-") {
					_ = os.Remove(r)
				}
			}
		}
		_ = os.Remove(filepath.Join(dir, "manifest.json"))
		if os.Remove(dir) == nil { // non-recursive: a directory holding anything else is left alone
			gone = append(gone, e.Name())
		}
	}
	return gone
}

// ---- liveness ---------------------------------------------------------------------------------------

// liveWorkspaces returns the workspace paths of shim-host sessions whose host process is alive. Anything it
// cannot determine yields "?", which keeps every workspace.
func liveWorkspaces(hostsDir string) []string {
	if hostsDir == "" {
		return nil
	}
	dirs, err := os.ReadDir(hostsDir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return []string{"?"}
	}
	var out []string
	for _, d := range dirs {
		if !d.IsDir() {
			continue
		}
		p := filepath.Join(hostsDir, d.Name())
		alive, err := shimHostRunning(filepath.Join(p, "launch.json"))
		if err != nil {
			return []string{"?"}
		}
		if !alive {
			continue
		}
		var meta struct {
			ID        string `json:"id"`
			Workspace string `json:"workspace"`
			AuthDir   string `json:"auth_dir"`
		}
		b, err := os.ReadFile(filepath.Join(p, "meta.json")) //nolint:gosec // G304: meta.json inside the worker hosts dir
		if err != nil || json.Unmarshal(b, &meta) != nil {
			out = append(out, "?") // a live host we cannot map: fail closed for every workspace
			continue
		}
		out = append(out, meta.ID, meta.Workspace, meta.AuthDir)
	}
	return out
}

// shimHostRunning reports whether a shim-host is running for a launch descriptor. Unlike the package's pgrep seam,
// "no match" (exit 1) is told apart from a failure to look (pgrep missing, /proc unreadable).
func shimHostRunning(launch string) (bool, error) {
	err := exec.Command("pgrep", "-f", "shim-host --launch "+launch).Run() //nolint:gosec // G204: fixed binary, descriptor path under the hosts dir
	if err == nil {
		return true, nil
	}
	var ee *exec.ExitError
	if errors.As(err, &ee) && ee.ExitCode() == 1 {
		return false, nil
	}
	return false, err
}

func hasLive(live []string, ws, name string) bool {
	for _, l := range live {
		if l == "?" || l == name || (l != "" && (within(ws, l) || l == ws)) {
			return true
		}
	}
	return false
}

func within(dir, p string) bool {
	rel, err := filepath.Rel(dir, p)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func inBusy(busy []string, ws string) bool {
	for _, c := range busy {
		if within(ws, c) {
			return true
		}
	}
	return false
}

// evalExisting resolves symlinks for the deepest existing ancestor of p.
func evalExisting(p string) (string, error) {
	rest := ""
	for {
		if r, err := filepath.EvalSymlinks(p); err == nil {
			return filepath.Join(r, rest), nil
		}
		parent := filepath.Dir(p)
		if parent == p {
			return "", fs.ErrNotExist
		}
		rest = filepath.Join(filepath.Base(p), rest)
		p = parent
	}
}

// processCwds lists every process's working directory. A process that exits mid-scan is ignored, and so is
// one whose cwd is not readable to us (EACCES: other users', non-dumpable sshd children); any other failure means the scan is incomplete.
func processCwds() ([]string, error) {
	ents, err := os.ReadDir("/proc")
	if err != nil {
		return nil, err
	}
	var out []string
	for _, e := range ents {
		if _, err := strconv.Atoi(e.Name()); err != nil {
			continue
		}
		c, err := os.Readlink(filepath.Join("/proc", e.Name(), "cwd"))
		if err == nil {
			out = append(out, c)
			continue
		}
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if errors.Is(err, fs.ErrPermission) {
			continue // root's, and non-dumpable privilege-separated children (sshd-session): never a worker agent
		}
		return nil, fmt.Errorf("pid %s: %w", e.Name(), err)
	}
	return out, nil
}

// removeTree deletes a workspace, making read-only trees (Go module cache, chmod a-w checkouts) writable first.
func removeTree(p string) error {
	_ = filepath.WalkDir(p, func(path string, d fs.DirEntry, err error) error {
		if d != nil && d.IsDir() {
			_ = os.Chmod(path, 0o700) //nolint:gosec // G302/G122: directories only, inside a workspace this tool is deleting
		}
		return nil
	})
	return os.RemoveAll(p)
}

func inGit(rel string) bool {
	for _, part := range strings.Split(filepath.ToSlash(rel), "/") {
		if part == ".git" {
			return true
		}
	}
	return false
}

// sameEntries compares path, type, mode, size and mtime of every archived entry across two walks.
func sameEntries(a, b *wsSnapshot) bool {
	if len(a.include) != len(b.include) {
		return false
	}
	for i := range a.include {
		x, y := a.include[i], b.include[i]
		if x.rel != y.rel || x.info.Mode() != y.info.Mode() || x.info.Size() != y.info.Size() || !x.info.ModTime().Equal(y.info.ModTime()) {
			return false
		}
	}
	return true
}

// lockArchiveDir serializes apply runs: two passes would share partial files, the manifest and retention.
func lockArchiveDir(dir string) (func(), error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, ".workspace-gc.lock"), os.O_CREATE|os.O_RDWR, 0o600) //nolint:gosec // G304: lock file inside the archive dir
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil { //nolint:gosec // G115: fd fits an int
		_ = f.Close()
		return nil, fmt.Errorf("workspace gc: another run holds %s: %w", f.Name(), err)
	}
	return func() { _ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN); _ = f.Close() }, nil //nolint:gosec // G115: fd fits an int
}
