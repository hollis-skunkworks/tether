package workspace

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
)

// Default limits.
const (
	DefaultMaxBytes     int64 = 2 << 30 // 2 GiB of regular-file content
	DefaultMaxFiles           = 200_000 // entries: files, directories and links
	DefaultMaxFileBytes int64 = 1 << 30 // 1 GiB for a single file
)

// Limits bound a copy or an upload. Zero fields take the defaults.
type Limits struct {
	// MaxBytes caps the total size of regular files (a hardlink counts its target's size).
	MaxBytes int64
	// MaxFiles caps the number of entries: files, directories and links.
	MaxFiles int
	// MaxFileBytes caps a single regular file.
	MaxFileBytes int64
	// MaxArchiveBytes caps the raw tar stream of an upload. The default is MaxBytes plus
	// 4 KiB of header room per entry plus 1 MiB.
	MaxArchiveBytes int64
}

func (l Limits) withDefaults() Limits {
	if l.MaxBytes <= 0 {
		l.MaxBytes = DefaultMaxBytes
	}
	if l.MaxFiles <= 0 {
		l.MaxFiles = DefaultMaxFiles
	}
	if l.MaxFileBytes <= 0 {
		l.MaxFileBytes = DefaultMaxFileBytes
	}
	if l.MaxArchiveBytes <= 0 {
		l.MaxArchiveBytes = l.MaxBytes + int64(l.MaxFiles)*4096 + 1<<20
	}
	return l
}

// budget counts what a copy or extraction has planted against its limits.
type budget struct {
	lim     Limits
	entries int
	files   int
	bytes   int64
}

func (b *budget) entry(label, rel string) error {
	b.entries++
	if b.entries > b.lim.MaxFiles {
		return fmt.Errorf("%w: %s: more than %d entries (at %s)", ErrTooLarge, label, b.lim.MaxFiles, rel)
	}
	return nil
}

func (b *budget) file(label, rel string, size int64) error {
	if size > b.lim.MaxFileBytes {
		return fmt.Errorf("%w: %s: %s is %d bytes, over the per-file limit of %d", ErrTooLarge, label, rel, size, b.lim.MaxFileBytes)
	}
	b.files++
	b.bytes += size
	if b.bytes > b.lim.MaxBytes {
		return fmt.Errorf("%w: %s: more than %d bytes (at %s)", ErrTooLarge, label, b.lim.MaxBytes, rel)
	}
	return nil
}

// copier copies a host-local tree without following links inside it.
type copier struct {
	label    string
	budget   *budget
	exclude  []string
	fileMode func(os.FileMode) os.FileMode
	dirMode  func(os.FileMode) os.FileMode
	root     string // source root of the current copyDir
}

func (c *copier) excluded(rel string) bool {
	return matchesAny(c.exclude, rel)
}

func matchesAny(globs []string, rel string) bool {
	base := path.Base(rel)
	for _, g := range globs {
		if ok, _ := path.Match(g, rel); ok {
			return true
		}
		if ok, _ := path.Match(g, base); ok {
			return true
		}
	}
	return false
}

// copyPath copies src (a file or a directory) to dst, which must not exist.
func (c *copier) copyPath(src, dst string) error {
	fi, err := os.Lstat(src)
	if err != nil {
		return fmt.Errorf("workspace: %s: %w", c.label, err)
	}
	switch {
	case fi.IsDir():
		if err := os.Mkdir(dst, 0o700); err != nil {
			return fmt.Errorf("workspace: %w", err)
		}
		if err := c.copyDir(src, dst); err != nil {
			return err
		}
		return os.Chmod(dst, c.dirMode(fi.Mode()))
	case fi.Mode().IsRegular():
		name := filepath.Base(src)
		if err := c.budget.entry(c.label, name); err != nil {
			return err
		}
		if err := c.budget.file(c.label, name, fi.Size()); err != nil {
			return err
		}
		return c.copyFile(src, dst, name, fi)
	default:
		return fmt.Errorf("%w: %s: %s is not a regular file or directory", ErrInvalid, c.label, src)
	}
}

// copyDir copies the contents of directory src into the existing directory dst.
func (c *copier) copyDir(src, dst string) error {
	c.root = src
	return c.walk("", dst)
}

func (c *copier) walk(rel, dstDir string) error {
	srcDir := filepath.Join(c.root, filepath.FromSlash(rel))
	ents, err := os.ReadDir(srcDir)
	if err != nil {
		return fmt.Errorf("workspace: %s: %w", c.label, err)
	}
	for _, de := range ents {
		r := path.Join(rel, de.Name())
		if c.excluded(r) {
			continue
		}
		if strings.ContainsAny(de.Name(), "\n") {
			return fmt.Errorf("%w: %s: %q: newline in a file name", ErrInvalid, c.label, r)
		}
		fi, err := de.Info()
		if err != nil {
			return fmt.Errorf("workspace: %s: %w", c.label, err)
		}
		src := filepath.Join(srcDir, de.Name())
		dst := filepath.Join(dstDir, de.Name())
		if err := c.budget.entry(c.label, r); err != nil {
			return err
		}
		switch m := fi.Mode(); {
		case m.IsDir():
			if err := os.Mkdir(dst, 0o700); err != nil {
				return fmt.Errorf("workspace: %w", err)
			}
			if err := c.walk(r, dst); err != nil {
				return err
			}
			if err := os.Chmod(dst, c.dirMode(m)); err != nil {
				return fmt.Errorf("workspace: %w", err)
			}
		case m&fs.ModeSymlink != 0:
			target, err := os.Readlink(src)
			if err != nil {
				return fmt.Errorf("workspace: %s: %w", c.label, err)
			}
			if err := checkLink(c.root, r, target, c.excluded); err != nil {
				return fmt.Errorf("%w: %s: %v", ErrInvalid, c.label, err)
			}
			if err := os.Symlink(target, dst); err != nil {
				return fmt.Errorf("workspace: %w", err)
			}
		case m.IsRegular():
			if err := c.budget.file(c.label, r, fi.Size()); err != nil {
				return err
			}
			if err := c.copyFile(src, dst, r, fi); err != nil {
				return err
			}
		default:
			return fmt.Errorf("%w: %s: %s is a special file (%s)", ErrInvalid, c.label, r, m.Type())
		}
	}
	return nil
}

func (c *copier) copyFile(src, dst, rel string, fi os.FileInfo) error {
	in, err := os.OpenFile(src, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return fmt.Errorf("workspace: %s: %w", c.label, err)
	}
	defer in.Close()
	if st, err := in.Stat(); err != nil || !st.Mode().IsRegular() {
		return fmt.Errorf("%w: %s: %s changed while copying", ErrInvalid, c.label, rel)
	}
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return fmt.Errorf("workspace: %w", err)
	}
	n, err := io.Copy(out, io.LimitReader(in, fi.Size()+1))
	if err == nil && n > fi.Size() {
		err = fmt.Errorf("%w: %s: %s grew while copying", ErrInvalid, c.label, rel)
	}
	if err == nil {
		c.budget.bytes -= fi.Size() - n
		err = out.Chmod(c.fileMode(fi.Mode()))
	}
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err != nil && !errors.Is(err, ErrInvalid) {
		err = fmt.Errorf("workspace: %w", err)
	}
	return err
}

func splitPath(p string) []string {
	var out []string
	for c := range strings.SplitSeq(p, "/") {
		if c != "" && c != "." {
			out = append(out, c)
		}
	}
	return out
}

// maxLinkHops bounds symlink chains, like the kernel's limit.
const maxLinkHops = 40

// checkLink reports whether the symlink at rel (slash-separated, relative to root) with
// target resolves inside root. It follows chains of links inside root and refuses any
// absolute target and any step that leaves root, even one that comes back. Components that
// don't exist, or that skip reports as excluded, are resolved lexically.
func checkLink(root, rel, target string, skip func(string) bool) error {
	if target == "" {
		return fmt.Errorf("symlink %s has an empty target", rel)
	}
	if strings.HasPrefix(target, "/") || filepath.IsAbs(target) {
		return fmt.Errorf("symlink %s -> %s is absolute", rel, target)
	}
	cur := splitPath(path.Dir(rel))
	pending := splitPath(target)
	virtual := 0 // trailing components of cur that are resolved lexically
	hops := 0
	for len(pending) > 0 {
		c := pending[0]
		pending = pending[1:]
		if c == ".." {
			if len(cur) == 0 {
				return fmt.Errorf("symlink %s -> %s escapes the tree", rel, target)
			}
			cur = cur[:len(cur)-1]
			if virtual > 0 {
				virtual--
			}
			continue
		}
		next := append(slices.Clone(cur), c)
		if virtual > 0 {
			cur, virtual = next, virtual+1
			continue
		}
		nrel := strings.Join(next, "/")
		if skip != nil && skip(nrel) {
			cur, virtual = next, 1
			continue
		}
		fi, err := os.Lstat(filepath.Join(root, filepath.FromSlash(nrel)))
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR) {
				cur, virtual = next, 1
				continue
			}
			return err
		}
		if fi.Mode()&fs.ModeSymlink == 0 {
			cur = next
			continue
		}
		hops++
		if hops > maxLinkHops {
			return fmt.Errorf("symlink %s -> %s: too many levels of links", rel, target)
		}
		t, err := os.Readlink(filepath.Join(root, filepath.FromSlash(nrel)))
		if err != nil {
			return err
		}
		if t == "" || strings.HasPrefix(t, "/") || filepath.IsAbs(t) {
			return fmt.Errorf("symlink %s -> %s escapes the tree through %s -> %s", rel, target, nrel, t)
		}
		pending = append(splitPath(t), pending...)
	}
	return nil
}

// validateLinks checks every symlink under root with checkLink. A root that isn't a
// directory has nothing to check.
func validateLinks(root, label string) error {
	if fi, err := os.Lstat(root); err != nil || !fi.IsDir() {
		return nil
	}
	return filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return fmt.Errorf("workspace: %w", err)
		}
		if d.Type()&fs.ModeSymlink == 0 {
			return nil
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		target, err := os.Readlink(p)
		if err != nil {
			return fmt.Errorf("workspace: %w", err)
		}
		if err := checkLink(root, filepath.ToSlash(rel), target, nil); err != nil {
			return fmt.Errorf("%w: %s: %v", ErrInvalid, label, err)
		}
		return nil
	})
}

// sealTree makes the tree at root read-only: regular files get fileMode(mode), directories
// (root included) 0555. Symlinks are left alone.
func sealTree(root string, fileMode func(os.FileMode) os.FileMode) error {
	var dirs []string
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return fmt.Errorf("workspace: %w", err)
		}
		switch {
		case d.IsDir():
			dirs = append(dirs, p)
		case d.Type().IsRegular():
			info, err := d.Info()
			if err != nil {
				return fmt.Errorf("workspace: %w", err)
			}
			if err := os.Chmod(p, fileMode(info.Mode())); err != nil {
				return fmt.Errorf("workspace: %w", err)
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, d := range slices.Backward(dirs) {
		if err := os.Chmod(d, 0o555); err != nil {
			return fmt.Errorf("workspace: %w", err)
		}
	}
	return nil
}

// makeWritable gives the owner write access to every directory under root so the tree can
// be removed. It is used only on trees this package created (store temp dirs).
func makeWritable(root string) {
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err == nil && d.IsDir() {
			_ = os.Chmod(p, 0o700)
		}
		return nil
	})
}
