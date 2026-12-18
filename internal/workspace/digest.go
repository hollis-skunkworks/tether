package workspace

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
)

// Canonical tree digest.
//
// A tree's manifest has one line per entry below its root (the root itself excluded),
// sorted bytewise by path:
//
//	<relpath>\0<type>\0<hash>\n
//
// relpath is slash-separated and relative to the root. type is "d" (directory), "f"
// (regular file), "x" (regular file with any execute bit), "l" (symlink) or "?" (anything
// else; only Verify can meet one). hash is the lowercase hex sha256 of a file's content or
// of a symlink's target string, and empty for a directory or "?". The digest is
// "sha256:<hex>" of the manifest bytes, and "" for a tree with no entries. Write bits and
// other permission bits are not part of the digest, so a read-only staged tree and its
// owner-writable copy have the same digest.

type entry struct {
	rel, typ, sum string
}

// TreeDigest is the canonical digest of the tree at root ("" when it has no entries). It
// never follows symlinks.
func TreeDigest(root string) (string, error) {
	m, err := manifest(root)
	if err != nil {
		return "", err
	}
	return digestOf(m), nil
}

func manifest(root string) ([]entry, error) {
	fi, err := os.Lstat(root)
	if err != nil {
		return nil, fmt.Errorf("workspace: %w", err)
	}
	if !fi.IsDir() {
		return nil, fmt.Errorf("%w: %s is not a directory", ErrInvalid, root)
	}
	var out []entry
	err = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return fmt.Errorf("workspace: %w", err)
		}
		if p == root {
			return nil
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		e := entry{rel: filepath.ToSlash(rel)}
		switch t := d.Type(); {
		case t.IsDir():
			e.typ = "d"
		case t&fs.ModeSymlink != 0:
			target, err := os.Readlink(p)
			if err != nil {
				return fmt.Errorf("workspace: %w", err)
			}
			e.typ, e.sum = "l", hashString(target)
		case t.IsRegular():
			info, err := d.Info()
			if err != nil {
				return fmt.Errorf("workspace: %w", err)
			}
			e.typ = "f"
			if info.Mode()&0o111 != 0 {
				e.typ = "x"
			}
			if e.sum, err = hashFile(p); err != nil {
				return err
			}
		default:
			e.typ = "?"
		}
		out = append(out, e)
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool { return out[i].rel < out[j].rel })
	return out, nil
}

// hashFile hashes a regular file's content without following a link or blocking on a
// file that was swapped for a fifo.
func hashFile(p string) (string, error) {
	f, err := os.OpenFile(p, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return "", fmt.Errorf("workspace: %w", err)
	}
	defer f.Close()
	if fi, err := f.Stat(); err != nil || !fi.Mode().IsRegular() {
		return "", fmt.Errorf("%w: %s changed while reading", ErrInvalid, p)
	}
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", fmt.Errorf("workspace: %w", err)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func hashString(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func encodeManifest(m []entry) []byte {
	var b bytes.Buffer
	for _, e := range m {
		b.WriteString(e.rel)
		b.WriteByte(0)
		b.WriteString(e.typ)
		b.WriteByte(0)
		b.WriteString(e.sum)
		b.WriteByte('\n')
	}
	return b.Bytes()
}

func decodeManifest(data []byte) ([]entry, error) {
	var out []entry
	for line := range strings.SplitSeq(string(data), "\n") {
		if line == "" {
			continue
		}
		f := strings.Split(line, "\x00")
		if len(f) != 3 {
			return nil, fmt.Errorf("%w: malformed manifest line", ErrInvalid)
		}
		out = append(out, entry{rel: f[0], typ: f[1], sum: f[2]})
	}
	return out, nil
}

func digestBytes(b []byte) string {
	sum := sha256.Sum256(b)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func digestOf(m []entry) string {
	if len(m) == 0 {
		return ""
	}
	return digestBytes(encodeManifest(m))
}

// diffManifests lists the paths that differ between two manifests, sorted.
func diffManifests(old, cur []entry) []string {
	a := make(map[string]entry, len(old))
	for _, e := range old {
		a[e.rel] = e
	}
	var out []string
	for _, e := range cur {
		if o, ok := a[e.rel]; !ok || o != e {
			out = append(out, e.rel)
		}
		delete(a, e.rel)
	}
	for rel := range a {
		out = append(out, rel)
	}
	sort.Strings(out)
	return out
}
