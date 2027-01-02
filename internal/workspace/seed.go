package workspace

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
)

// SeedFile names a host-local file to place in an adapter's private runtime directory.
type SeedFile struct {
	// Source is the host-local absolute path of the file.
	Source string
	// Target is the destination, slash-separated and relative to <Runtime>/<adapter>.
	Target string
	// Link places a symlink to Source instead of a copy, for state that is explicitly
	// shared with the host (writes go to the host file).
	Link bool
}

var adapterRe = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)

// EnsureRuntime creates <Runtime>/<adapter> (0700) and returns RuntimeEnv for it. Agent
// CLIs such as codex refuse a state directory that doesn't exist.
func EnsureRuntime(l Layout, adapter string) (map[string]string, error) {
	if _, err := runtimeDir(l, adapter); err != nil {
		return nil, err
	}
	return RuntimeEnv(adapter, l), nil
}

func runtimeDir(l Layout, adapter string) (string, error) {
	if !adapterRe.MatchString(adapter) {
		return "", fmt.Errorf("%w: adapter %q", ErrInvalid, adapter)
	}
	if l.Runtime == "" {
		return "", fmt.Errorf("%w: layout has no runtime directory", ErrInvalid)
	}
	dir := filepath.Join(l.Runtime, adapter)
	if err := mkdirReal(dir); err != nil {
		return "", err
	}
	return dir, nil
}

// mkdirReal makes dir 0700 if it is missing and refuses one that is not a real directory
// (a symlink planted by the agent, say).
func mkdirReal(dir string) error {
	err := os.Mkdir(dir, 0o700)
	if err == nil || !errors.Is(err, fs.ErrExist) {
		if err != nil {
			return fmt.Errorf("workspace: %w", err)
		}
		return nil
	}
	fi, err := os.Lstat(dir)
	if err != nil {
		return fmt.Errorf("workspace: %w", err)
	}
	if !fi.IsDir() {
		return fmt.Errorf("%w: %s is not a directory", ErrInvalid, dir)
	}
	return nil
}

// Seed places files into the adapter's private runtime directory <Runtime>/<adapter>: a
// copy made 0600, or with Link a symlink to the host file. An existing target is replaced
// atomically. Seed records nothing about the files and never puts their contents in an
// error.
func Seed(l Layout, adapter string, files []SeedFile) error {
	dir, err := runtimeDir(l, adapter)
	if err != nil {
		return err
	}
	for _, f := range files {
		if err := seedOne(dir, f); err != nil {
			return err
		}
	}
	return nil
}

func seedOne(dir string, f SeedFile) error {
	if !filepath.IsAbs(f.Source) {
		return fmt.Errorf("%w: seed source %q is not absolute", ErrInvalid, f.Source)
	}
	t := f.Target
	if t == "" || strings.HasPrefix(t, "/") || path.Clean(t) != t || t == "." || strings.Contains(t, "\n") {
		return fmt.Errorf("%w: seed target %q", ErrInvalid, f.Target)
	}
	for _, c := range strings.Split(t, "/") {
		if c == ".." {
			return fmt.Errorf("%w: seed target %q", ErrInvalid, f.Target)
		}
	}
	parent := dir
	comps := strings.Split(t, "/")
	for _, c := range comps[:len(comps)-1] {
		parent = filepath.Join(parent, c)
		if err := mkdirReal(parent); err != nil {
			return err
		}
	}
	dst := filepath.Join(parent, comps[len(comps)-1])
	tmp := filepath.Join(parent, ".seed-"+comps[len(comps)-1]+".tmp")
	_ = os.Remove(tmp) // a leftover from an interrupted Seed of this same target
	if f.Link {
		if err := os.Symlink(f.Source, tmp); err != nil {
			return fmt.Errorf("workspace: seed %s: %w", t, err)
		}
	} else if err := copySeed(f.Source, tmp); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("workspace: seed %s: %w", t, err)
	}
	if err := os.Rename(tmp, dst); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("workspace: seed %s: %w", t, err)
	}
	return nil
}

func copySeed(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	if fi, err := in.Stat(); err != nil || !fi.Mode().IsRegular() {
		return fmt.Errorf("%w: %s is not a regular file", ErrInvalid, src)
	}
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, err = io.Copy(out, in)
	if err == nil {
		err = out.Chmod(0o600)
	}
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	return err
}

// LinkAgyLogin prefers a complete unified pair. Only missing files allow
// fallback to the single-file login. Validate the chosen set before linking.
func LinkAgyLogin(l Layout, dir string) error {
	if !filepath.IsAbs(dir) || !filepath.IsAbs(l.Home) {
		return fmt.Errorf("%w: Agy login directory and workspace HOME must be absolute", ErrInvalid)
	}
	const single = "antigravity-oauth-token"
	const unified = single + "-unified"
	names := []string{unified, unified + "-session"}
	if err := checkLoginFiles(dir, names); err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		names = []string{single}
		if err := checkLoginFiles(dir, names); err != nil {
			return err
		}
	}
	for _, name := range names {
		if err := seedOne(l.Home, SeedFile{
			Source: filepath.Join(dir, name), Target: ".gemini/antigravity-cli/" + name, Link: true,
		}); err != nil {
			return err
		}
	}
	return nil
}

func checkLoginFiles(dir string, names []string) error {
	for _, name := range names {
		info, err := os.Lstat(filepath.Join(dir, name))
		if err != nil {
			return fmt.Errorf("workspace: Agy login: %w", err)
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("%w: Agy login %s must be a regular file", ErrInvalid, name)
		}
	}
	return nil
}
