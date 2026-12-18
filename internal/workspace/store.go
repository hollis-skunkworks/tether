package workspace

import (
	"archive/tar"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Store holds staged uploads: immutable, digest-addressed file sets that a remote client
// sends as a tar stream. Each lives at <dir>/<ref>/ with its tree under tree/ (read-only)
// and its Staged record in staged.json. A ref is "stg_" and the first 32 hex characters of
// the sha256 of the raw tar bytes.
type Store struct {
	dir string
	// Limits bound each upload. Set before use; zero fields take the defaults.
	Limits Limits
	mu     sync.Mutex
}

// Staged describes a staged upload.
type Staged struct {
	Ref    string `json:"ref"`
	Digest string `json:"digest"` // sha256 of the raw tar bytes
	// TreeDigest is the canonical tree digest of the extracted tree.
	TreeDigest string    `json:"tree_digest,omitempty"`
	Files      int       `json:"files"`
	Bytes      int64     `json:"bytes"`
	CreatedAt  time.Time `json:"created_at"`
}

const (
	stagedFile = "staged.json"
	treeDir    = "tree"
)

// errBadRequest marks a malformed ref or digest (HTTP 400) as opposed to bad content.
var errBadRequest = fmt.Errorf("%w: bad request", ErrInvalid)

var (
	refRe    = regexp.MustCompile(`^stg_[0-9a-f]{32}$`)
	digestRe = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
)

// OpenStore opens (creating it 0700 if needed) the store at dir.
func OpenStore(dir string) (*Store, error) {
	if !filepath.IsAbs(dir) {
		return nil, fmt.Errorf("%w: store dir %q is not absolute", ErrInvalid, dir)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("workspace: store: %w", err)
	}
	return &Store{dir: dir}, nil
}

// ParseDigest normalizes a "sha256:<hex>" digest, or fails with ErrInvalid.
func ParseDigest(d string) (string, error) {
	d = strings.ToLower(strings.TrimSpace(d))
	if !digestRe.MatchString(d) {
		return "", fmt.Errorf("%w: digest must be sha256:<64 hex>", errBadRequest)
	}
	return d, nil
}

// RefFor is the staging ref of a raw tar digest.
func RefFor(digest string) string {
	return "stg_" + strings.TrimPrefix(digest, "sha256:")[:32]
}

// Put stages the tar stream r. wantDigest is "sha256:<hex>" of the raw tar bytes; a
// mismatch is ErrDigest and publishes nothing. Putting a digest that is already staged
// returns the existing Staged once the stream is checked against it.
func (s *Store) Put(r io.Reader, wantDigest string) (Staged, error) {
	st, _, err := s.put(r, wantDigest)
	return st, err
}

func (s *Store) put(r io.Reader, wantDigest string) (Staged, bool, error) {
	want, err := ParseDigest(wantDigest)
	if err != nil {
		return Staged{}, false, err
	}
	ref := RefFor(want)
	lim := s.Limits.withDefaults()

	if existing, err := s.load(ref); err == nil {
		if existing.Digest != want {
			return Staged{}, false, fmt.Errorf("%w: ref %s holds %s", ErrConflict, ref, existing.Digest)
		}
		cr := &capReader{r: r, max: lim.MaxArchiveBytes}
		h := sha256.New()
		_, err := io.Copy(h, cr)
		if err := cr.classify(err); err != nil {
			return Staged{}, false, err
		}
		if got := "sha256:" + hex.EncodeToString(h.Sum(nil)); got != want {
			return Staged{}, false, fmt.Errorf("%w: got %s, want %s", ErrDigest, got, want)
		}
		return existing, true, nil
	} else if !errors.Is(err, ErrNotFound) {
		return Staged{}, false, err
	}

	tmp, err := os.MkdirTemp(s.dir, ".tmp-")
	if err != nil {
		return Staged{}, false, fmt.Errorf("workspace: store: %w", err)
	}
	published := false
	defer func() {
		if !published {
			makeWritable(tmp)
			_ = os.RemoveAll(tmp)
		}
	}()
	tree := filepath.Join(tmp, treeDir)
	if err := os.Mkdir(tree, 0o700); err != nil {
		return Staged{}, false, fmt.Errorf("workspace: store: %w", err)
	}

	cr := &capReader{r: r, max: lim.MaxArchiveBytes}
	h := sha256.New()
	tee := io.TeeReader(cr, h)
	b := &budget{lim: lim}
	xerr := extractTar(tee, tree, b)
	if errors.Is(xerr, ErrTooLarge) {
		return Staged{}, false, xerr
	}
	_, derr := io.Copy(io.Discard, tee) // the digest covers every byte, trailing ones too
	if err := cr.classify(derr); err != nil {
		return Staged{}, false, err
	}
	if got := "sha256:" + hex.EncodeToString(h.Sum(nil)); got != want {
		return Staged{}, false, fmt.Errorf("%w: got %s, want %s", ErrDigest, got, want)
	}
	if xerr != nil {
		return Staged{}, false, xerr
	}
	if err := validateLinks(tree, "archive"); err != nil {
		return Staged{}, false, stripRoot(err, tree)
	}
	td, err := TreeDigest(tree)
	if err != nil {
		return Staged{}, false, err
	}
	if err := sealTree(tree, func(m os.FileMode) os.FileMode { return m.Perm()&^0o222 | 0o400 }); err != nil {
		return Staged{}, false, err
	}
	st := Staged{Ref: ref, Digest: want, TreeDigest: td, Files: b.files, Bytes: b.bytes, CreatedAt: time.Now().UTC()}
	js, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return Staged{}, false, err
	}
	if err := writeNew(filepath.Join(tmp, stagedFile), append(js, '\n'), 0o444); err != nil {
		return Staged{}, false, err
	}
	// Publish, then seal: macOS (and BSD) refuse to rename a directory without write permission on
	// it, so the entry is renamed while still owner-writable and sealed (0555) right after, under the
	// store lock. An entry that cannot be sealed is withdrawn, never left writable (CW-20261218-0032).
	dst := filepath.Join(s.dir, ref)
	s.mu.Lock()
	err = renameDir(tmp, dst)
	if err == nil {
		published = true
		if cerr := os.Chmod(dst, 0o555); cerr != nil {
			makeWritable(dst)
			_ = os.RemoveAll(dst)
			s.mu.Unlock()
			return Staged{}, false, fmt.Errorf("workspace: store: seal %s: %w", ref, cerr)
		}
	}
	s.mu.Unlock()
	if err != nil {
		// Another Put of the same digest won the race: return what it published.
		if existing, lerr := s.load(ref); lerr == nil {
			if existing.Digest == want {
				return existing, true, nil
			}
			return Staged{}, false, fmt.Errorf("%w: ref %s holds %s", ErrConflict, ref, existing.Digest)
		}
		return Staged{}, false, fmt.Errorf("workspace: store: publish %s: %w", ref, err)
	}
	return st, false, nil
}

// renameDir publishes a staged entry (a variable so tests can hold it to macOS rename semantics).
var renameDir = os.Rename

// stripRoot keeps host paths out of errors a remote client sees.
func stripRoot(err error, root string) error {
	msg := strings.ReplaceAll(err.Error(), root+string(filepath.Separator), "")
	msg = strings.ReplaceAll(msg, root, ".")
	if errors.Is(err, ErrInvalid) {
		return fmt.Errorf("%w: %s", ErrInvalid, strings.TrimPrefix(msg, ErrInvalid.Error()+": "))
	}
	return errors.New(msg)
}

// Get returns the staged upload ref and the directory holding its read-only tree.
func (s *Store) Get(ref string) (Staged, string, error) {
	st, err := s.load(ref)
	if err != nil {
		return Staged{}, "", err
	}
	return st, filepath.Join(s.dir, ref, treeDir), nil
}

func (s *Store) load(ref string) (Staged, error) {
	if !refRe.MatchString(ref) {
		return Staged{}, fmt.Errorf("%w: ref %q", errBadRequest, ref)
	}
	data, err := os.ReadFile(filepath.Join(s.dir, ref, stagedFile))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return Staged{}, fmt.Errorf("%w: %s", ErrNotFound, ref)
		}
		return Staged{}, fmt.Errorf("workspace: store: %w", err)
	}
	var st Staged
	if err := json.Unmarshal(data, &st); err != nil {
		return Staged{}, fmt.Errorf("workspace: store: %s: %w", ref, err)
	}
	if st.Ref != ref {
		return Staged{}, fmt.Errorf("workspace: store: %s records ref %s", ref, st.Ref)
	}
	return st, nil
}

// capReader bounds a stream and remembers why reading stopped.
type capReader struct {
	r    io.Reader
	max  int64
	n    int64
	over bool
	err  error // first read error other than EOF
}

var errOverCap = errors.New("archive over its size limit")

func (c *capReader) Read(p []byte) (int, error) {
	if c.over {
		return 0, errOverCap
	}
	if room := c.max + 1 - c.n; int64(len(p)) > room {
		p = p[:room]
	}
	n, err := c.r.Read(p)
	c.n += int64(n)
	if c.n > c.max {
		c.over = true
		return n, errOverCap
	}
	if err != nil && err != io.EOF && c.err == nil {
		c.err = err
	}
	return n, err
}

// classify turns the state of a finished read into the error to report, if any.
func (c *capReader) classify(err error) error {
	switch {
	case c.over:
		return fmt.Errorf("%w: archive is over %d bytes", ErrTooLarge, c.max)
	case c.err != nil:
		var mbe *http.MaxBytesError
		if errors.As(c.err, &mbe) {
			return fmt.Errorf("%w: archive is over %d bytes", ErrTooLarge, mbe.Limit)
		}
		return fmt.Errorf("workspace: reading archive: %w", c.err)
	case err != nil:
		return fmt.Errorf("workspace: reading archive: %w", err)
	}
	return nil
}

// cleanEntryName validates a tar entry name and returns it cleaned ("" for the root).
func cleanEntryName(n string) (string, error) {
	if n == "" {
		return "", fmt.Errorf("%w: archive entry with an empty name", ErrInvalid)
	}
	if strings.HasPrefix(n, "/") {
		return "", fmt.Errorf("%w: archive entry %q is absolute", ErrInvalid, n)
	}
	if strings.ContainsAny(n, "\x00\n") {
		return "", fmt.Errorf("%w: archive entry %q has a control character", ErrInvalid, n)
	}
	for c := range strings.SplitSeq(n, "/") {
		if c == ".." {
			return "", fmt.Errorf("%w: archive entry %q contains ..", ErrInvalid, n)
		}
	}
	c := path.Clean(n)
	if c == "." {
		return "", nil
	}
	return c, nil
}

// ensureParents creates the parent directories of name under root, refusing any parent
// that exists as something other than a real directory, so nothing is written through a
// symlink.
func ensureParents(root, name string) error {
	cur := root
	comps := strings.Split(name, "/")
	for _, c := range comps[:len(comps)-1] {
		cur = filepath.Join(cur, c)
		fi, err := os.Lstat(cur)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			if err := os.Mkdir(cur, 0o700); err != nil {
				return fmt.Errorf("workspace: store: %w", err)
			}
		case err != nil:
			return fmt.Errorf("workspace: store: %w", err)
		case !fi.IsDir():
			return fmt.Errorf("%w: archive entry %q: a parent is not a directory", ErrInvalid, name)
		}
	}
	return nil
}

// extractTar extracts a tar stream into root, which must be an empty directory this
// package owns. Entries are regular files, directories, symlinks and hardlinks to earlier
// regular files in the archive; anything else is refused. Symlinks are checked once the
// whole tree is out.
func extractTar(r io.Reader, root string, b *budget) error {
	tr := tar.NewReader(r)
	for {
		h, err := tr.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			if errors.Is(err, errOverCap) {
				return err
			}
			return fmt.Errorf("%w: malformed archive: %v", ErrInvalid, err)
		}
		if h.Typeflag == tar.TypeXGlobalHeader {
			continue
		}
		name, err := cleanEntryName(h.Name)
		if err != nil {
			return err
		}
		if name == "" {
			if h.Typeflag == tar.TypeDir {
				continue
			}
			return fmt.Errorf("%w: archive entry %q is not a directory", ErrInvalid, h.Name)
		}
		if err := b.entry("archive", name); err != nil {
			return err
		}
		if err := ensureParents(root, name); err != nil {
			return err
		}
		dst := filepath.Join(root, filepath.FromSlash(name))
		switch h.Typeflag {
		case tar.TypeDir:
			fi, err := os.Lstat(dst)
			switch {
			case errors.Is(err, fs.ErrNotExist):
				if err := os.Mkdir(dst, 0o700); err != nil {
					return fmt.Errorf("workspace: store: %w", err)
				}
			case err != nil:
				return fmt.Errorf("workspace: store: %w", err)
			case !fi.IsDir():
				return fmt.Errorf("%w: archive entry %q conflicts with an earlier entry", ErrInvalid, name)
			}
		case tar.TypeReg:
			if h.Size < 0 {
				return fmt.Errorf("%w: archive entry %q has a negative size", ErrInvalid, name)
			}
			if err := b.file("archive", name, h.Size); err != nil {
				return err
			}
			f, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, 0o600)
			if err != nil {
				if errors.Is(err, fs.ErrExist) {
					return fmt.Errorf("%w: archive entry %q appears twice", ErrInvalid, name)
				}
				return fmt.Errorf("workspace: store: %w", err)
			}
			_, err = io.CopyN(f, tr, h.Size)
			if err == nil {
				err = f.Chmod(os.FileMode(h.Mode).Perm() | 0o600)
			}
			if cerr := f.Close(); err == nil {
				err = cerr
			}
			if err != nil {
				if errors.Is(err, errOverCap) {
					return err
				}
				return fmt.Errorf("%w: archive entry %q: %v", ErrInvalid, name, stripRoot(err, root))
			}
		case tar.TypeSymlink:
			t := h.Linkname
			if t == "" || strings.HasPrefix(t, "/") {
				return fmt.Errorf("%w: archive symlink %q -> %q is absolute or empty", ErrInvalid, name, t)
			}
			if err := os.Symlink(t, dst); err != nil {
				if errors.Is(err, fs.ErrExist) {
					return fmt.Errorf("%w: archive entry %q appears twice", ErrInvalid, name)
				}
				return fmt.Errorf("workspace: store: %w", err)
			}
		case tar.TypeLink:
			target, err := cleanEntryName(h.Linkname)
			if err != nil || target == "" {
				return fmt.Errorf("%w: archive hardlink %q -> %q leaves the tree", ErrInvalid, name, h.Linkname)
			}
			if err := ensureParents(root, target); err != nil {
				return fmt.Errorf("%w: archive hardlink %q -> %q: target not in the tree", ErrInvalid, name, h.Linkname)
			}
			src := filepath.Join(root, filepath.FromSlash(target))
			fi, err := os.Lstat(src)
			if err != nil || !fi.Mode().IsRegular() {
				return fmt.Errorf("%w: archive hardlink %q -> %q: target is not an earlier regular file", ErrInvalid, name, h.Linkname)
			}
			if err := b.file("archive", name, fi.Size()); err != nil {
				return err
			}
			if err := os.Link(src, dst); err != nil {
				if errors.Is(err, fs.ErrExist) {
					return fmt.Errorf("%w: archive entry %q appears twice", ErrInvalid, name)
				}
				return fmt.Errorf("workspace: store: %w", err)
			}
		default:
			return fmt.Errorf("%w: archive entry %q has unsupported type %q", ErrInvalid, name, string(h.Typeflag))
		}
	}
}

// Handler serves the store over HTTP. Routes are relative; mount it with
// http.StripPrefix so it sees "/" and "/{ref}":
//
//	POST /       body is a tar stream; digest from ?digest= or X-Content-Digest.
//	             201 with the Staged record, or 200 when it was already staged.
//	GET  /{ref}  200 with the Staged record.
//
// Errors are JSON {code, message}: 400 bad_request (missing or malformed digest),
// 404 not_found, 409 conflict (ref held by another digest), 413 too_large,
// 422 digest_mismatch or invalid_archive, 500 internal.
func (s *Store) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /{$}", s.handlePut)
	mux.HandleFunc("GET /{ref}", s.handleGet)
	return mux
}

func (s *Store) handlePut(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query().Get("digest")
	hd := r.Header.Get("X-Content-Digest")
	d := q
	if d == "" {
		d = hd
	}
	if d == "" {
		writeError(w, http.StatusBadRequest, "bad_request", "digest is required (?digest= or X-Content-Digest)")
		return
	}
	want, err := ParseDigest(d)
	if err != nil {
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	if q != "" && hd != "" {
		if other, err := ParseDigest(hd); err != nil || other != want {
			writeError(w, http.StatusBadRequest, "bad_request", "?digest= and X-Content-Digest disagree")
			return
		}
	}
	lim := s.Limits.withDefaults()
	if r.ContentLength > lim.MaxArchiveBytes {
		writeError(w, http.StatusRequestEntityTooLarge, "too_large", fmt.Sprintf("archive is over %d bytes", lim.MaxArchiveBytes))
		return
	}
	body := http.MaxBytesReader(w, r.Body, lim.MaxArchiveBytes+1)
	st, existed, err := s.put(body, want)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	code := http.StatusCreated
	if existed {
		code = http.StatusOK
	}
	writeJSON(w, code, st)
}

func (s *Store) handleGet(w http.ResponseWriter, r *http.Request) {
	st, err := s.load(r.PathValue("ref"))
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func writeStoreError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrTooLarge):
		writeError(w, http.StatusRequestEntityTooLarge, "too_large", err.Error())
	case errors.Is(err, ErrDigest):
		writeError(w, http.StatusUnprocessableEntity, "digest_mismatch", err.Error())
	case errors.Is(err, ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", err.Error())
	case errors.Is(err, ErrConflict):
		writeError(w, http.StatusConflict, "conflict", err.Error())
	case errors.Is(err, errBadRequest):
		writeError(w, http.StatusBadRequest, "bad_request", err.Error())
	case errors.Is(err, ErrInvalid):
		writeError(w, http.StatusUnprocessableEntity, "invalid_archive", err.Error())
	default:
		// Internal errors carry host paths; keep them off the wire.
		writeError(w, http.StatusInternalServerError, "internal", "internal error")
	}
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]string{"code": code, "message": msg})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
