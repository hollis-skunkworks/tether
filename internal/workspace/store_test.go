package workspace

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestPutRefusesUnsafeArchives(t *testing.T) {
	cases := map[string][]tarEntry{
		"dot-dot path":            {{name: "../x", body: "x"}},
		"nested dot-dot":          {{name: "a/../../x", body: "x"}},
		"absolute path":           {{name: "/etc/x", body: "x"}},
		"absolute symlink":        {{name: "l", typ: '2', link: "/etc/passwd"}},
		"escaping symlink":        {{name: "a/l", typ: '2', link: "../../x"}},
		"escaping symlink chain":  {{name: "d/up", typ: '2', link: ".."}, {name: "z", typ: '2', link: "d/up/.."}},
		"write through a symlink": {{name: "d/", typ: '5'}, {name: "l", typ: '2', link: "d"}, {name: "l/x", body: "x"}},
		"hardlink out of tree":    {{name: "h", typ: '1', link: "../etc/passwd"}},
		"hardlink absolute":       {{name: "h", typ: '1', link: "/etc/passwd"}},
		"hardlink to nothing":     {{name: "h", typ: '1', link: "missing"}},
		"hardlink to a symlink":   {{name: "l", typ: '2', link: "x"}, {name: "x", body: "x"}, {name: "h", typ: '1', link: "l"}},
		"char device":             {{name: "dev", typ: '3'}},
		"fifo":                    {{name: "p", typ: '6'}},
		"duplicate file":          {{name: "x", body: "1"}, {name: "x", body: "2"}},
	}
	for name, entries := range cases {
		t.Run(name, func(t *testing.T) {
			st, dir := openStore(t)
			tb := mkTar(t, entries...)
			_, err := st.Put(bytes.NewReader(tb), sha(tb))
			if !errors.Is(err, ErrInvalid) {
				t.Fatalf("err %v, want ErrInvalid", err)
			}
			if strings.Contains(err.Error(), dir) {
				t.Errorf("error leaks the store path: %v", err)
			}
			if ents := storeEntries(t, dir); len(ents) != 0 {
				t.Fatalf("store holds %v after a refused Put", ents)
			}
		})
	}
}

func TestPutDigestMismatchPublishesNothing(t *testing.T) {
	st, dir := openStore(t)
	tb := mkTar(t, tarEntry{name: "a", body: "a"})
	other := mkTar(t, tarEntry{name: "b", body: "b"})
	_, err := st.Put(bytes.NewReader(tb), sha(other))
	if !errors.Is(err, ErrDigest) {
		t.Fatalf("err %v, want ErrDigest", err)
	}
	if ents := storeEntries(t, dir); len(ents) != 0 {
		t.Fatalf("store holds %v", ents)
	}
	if _, _, err := st.Get(RefFor(sha(other))); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get after mismatch: %v", err)
	}
	// Trailing bytes after the tar end are part of the digest.
	padded := append(cloneBytes(tb), 'x')
	if _, err := st.Put(bytes.NewReader(padded), sha(tb)); !errors.Is(err, ErrDigest) {
		t.Fatalf("trailing bytes: %v, want ErrDigest", err)
	}
	if _, err := st.Put(bytes.NewReader(tb), "md5:abc"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("bad digest form: %v", err)
	}
}

func cloneBytes(b []byte) []byte { return append([]byte(nil), b...) }

func TestPutIsIdempotent(t *testing.T) {
	st, dir := openStore(t)
	tb := mkTar(t, tarEntry{name: "a/b.txt", body: "content"})
	d := sha(tb)
	first, err := st.Put(bytes.NewReader(tb), d)
	if err != nil {
		t.Fatal(err)
	}
	if first.Ref != "stg_"+strings.TrimPrefix(d, "sha256:")[:32] || first.Digest != d || first.Files != 1 || first.Bytes != 7 {
		t.Fatalf("staged %+v", first)
	}
	second, err := st.Put(bytes.NewReader(tb), strings.ToUpper(d[:7])+d[7:])
	if err != nil {
		t.Fatal(err)
	}
	if second != first {
		t.Fatalf("second Put %+v, want %+v", second, first)
	}
	if ents := storeEntries(t, dir); len(ents) != 1 || ents[0] != first.Ref {
		t.Fatalf("store holds %v", ents)
	}
	// The existing ref is not a shortcut around the digest check.
	if _, err := st.Put(strings.NewReader("not the tar"), d); !errors.Is(err, ErrDigest) {
		t.Fatalf("wrong body for a staged digest: %v", err)
	}
	got, tree, err := st.Get(first.Ref)
	if err != nil || got != first {
		t.Fatalf("Get %+v %v", got, err)
	}
	if readFile(t, filepath.Join(tree, "a", "b.txt")) != "content" {
		t.Fatal("tree content")
	}
	if _, _, err := st.Get("../etc"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("bad ref: %v", err)
	}
}

func TestConcurrentPutOfOneDigest(t *testing.T) {
	st, dir := openStore(t)
	var entries []tarEntry
	for i := range 50 {
		entries = append(entries, tarEntry{name: filepath.Join("d", string(rune('a'+i%26)), strings.Repeat("f", i+1)), body: strings.Repeat("x", 1000*i)})
	}
	tb := mkTar(t, entries...)
	d := sha(tb)
	const n = 8
	results := make([]Staged, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() { results[i], errs[i] = st.Put(bytes.NewReader(tb), d) })
	}
	wg.Wait()
	for i := range n {
		if errs[i] != nil {
			t.Fatalf("Put %d: %v", i, errs[i])
		}
		if results[i] != results[0] {
			t.Fatalf("Put %d returned %+v, Put 0 %+v", i, results[i], results[0])
		}
	}
	if ents := storeEntries(t, dir); len(ents) != 1 || ents[0] != results[0].Ref {
		t.Fatalf("store holds %v", ents)
	}
	if _, tree, err := st.Get(results[0].Ref); err != nil {
		t.Fatal(err)
	} else if td, _ := TreeDigest(tree); td != results[0].TreeDigest {
		t.Fatal("published tree does not match its record")
	}
}

func TestPutSizeCaps(t *testing.T) {
	big := strings.Repeat("x", 4096)
	for name, c := range map[string]struct {
		lim     Limits
		entries []tarEntry
	}{
		"per-file": {Limits{MaxFileBytes: 1000}, []tarEntry{{name: "a", body: big}}},
		"total":    {Limits{MaxBytes: 6000}, []tarEntry{{name: "a", body: big}, {name: "b", body: big}}},
		"entries":  {Limits{MaxFiles: 2}, []tarEntry{{name: "a/", typ: '5'}, {name: "a/b", body: "b"}, {name: "c", body: "c"}}},
		"raw":      {Limits{MaxArchiveBytes: 2048}, []tarEntry{{name: "a", body: big}}},
		"hardlink": {Limits{MaxBytes: 6000}, []tarEntry{{name: "a", body: big}, {name: "h", typ: '1', link: "a"}}},
	} {
		t.Run(name, func(t *testing.T) {
			st, dir := openStore(t)
			st.Limits = c.lim
			tb := mkTar(t, c.entries...)
			if _, err := st.Put(bytes.NewReader(tb), sha(tb)); !errors.Is(err, ErrTooLarge) {
				t.Fatalf("err %v, want ErrTooLarge", err)
			}
			if ents := storeEntries(t, dir); len(ents) != 0 {
				t.Fatalf("store holds %v", ents)
			}
		})
	}
}

func TestHandler(t *testing.T) {
	st, _ := openStore(t)
	st.Limits = Limits{MaxArchiveBytes: 64 << 10}
	srv := httptest.NewServer(http.StripPrefix("/v2/staging", st.Handler()))
	defer srv.Close()
	tb := mkTar(t, tarEntry{name: "f", body: "data"})
	d := sha(tb)

	do := func(method, path string, body []byte, hdr map[string]string) (int, map[string]any) {
		t.Helper()
		req, _ := http.NewRequest(method, srv.URL+"/v2/staging"+path, bytes.NewReader(body))
		for k, v := range hdr {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var m map[string]any
		if err := json.NewDecoder(resp.Body).Decode(&m); err != nil {
			t.Fatalf("%s %s: non-JSON body: %v", method, path, err)
		}
		return resp.StatusCode, m
	}

	code, m := do("POST", "/?digest="+d, tb, nil)
	if code != 201 || m["digest"] != d || m["ref"] != RefFor(d) {
		t.Fatalf("POST: %d %v", code, m)
	}
	if code, m = do("POST", "/", tb, map[string]string{"X-Content-Digest": d}); code != 200 || m["ref"] != RefFor(d) {
		t.Fatalf("repeat POST: %d %v", code, m)
	}
	if code, m = do("GET", "/"+RefFor(d), nil, nil); code != 200 || m["digest"] != d {
		t.Fatalf("GET: %d %v", code, m)
	}
	for _, c := range []struct {
		name   string
		method string
		path   string
		body   []byte
		hdr    map[string]string
		status int
		code   string
	}{
		{"no digest", "POST", "/", tb, nil, 400, "bad_request"},
		{"bad digest", "POST", "/?digest=sha256:zz", tb, nil, 400, "bad_request"},
		{"disagreeing digests", "POST", "/?digest=" + d, tb, map[string]string{"X-Content-Digest": sha([]byte("x"))}, 400, "bad_request"},
		{"mismatch", "POST", "/?digest=" + sha([]byte("other")), tb, nil, 422, "digest_mismatch"},
		{"unsafe", "POST", "/?digest=" + sha(mkTar(t, tarEntry{name: "../x", body: "x"})), mkTar(t, tarEntry{name: "../x", body: "x"}), nil, 422, "invalid_archive"},
		{"too large", "POST", "/?digest=" + d, bytes.Repeat([]byte{0}, 65<<10), nil, 413, "too_large"},
		{"unknown ref", "GET", "/stg_0123456789abcdef0123456789abcdef", nil, nil, 404, "not_found"},
		{"bad ref", "GET", "/nope", nil, nil, 400, "bad_request"},
	} {
		t.Run(c.name, func(t *testing.T) {
			code, m := do(c.method, c.path, c.body, c.hdr)
			if code != c.status || m["code"] != c.code || m["message"] == "" {
				t.Fatalf("%d %v, want %d %s", code, m, c.status, c.code)
			}
			if msg, _ := m["message"].(string); strings.Contains(msg, os.TempDir()) {
				t.Errorf("message leaks a host path: %s", msg)
			}
		})
	}
}

// macOS and BSD refuse to rename a directory the caller cannot write. Hold the store to that rule:
// a publish must rename an owner-writable entry and seal it (0555) afterwards (CW-20261218-0032).
func TestPublishRenamesBeforeSealing(t *testing.T) {
	prev := renameDir
	t.Cleanup(func() { renameDir = prev })
	renameDir = func(oldpath, newpath string) error {
		if fi, err := os.Stat(oldpath); err == nil && fi.IsDir() && fi.Mode().Perm()&0o200 == 0 {
			return &os.LinkError{Op: "rename", Old: oldpath, New: newpath, Err: os.ErrPermission}
		}
		return prev(oldpath, newpath)
	}
	st, dir := openStore(t)
	tb := mkTar(t, tarEntry{name: "a/b.txt", body: "content"})
	got, err := st.Put(bytes.NewReader(tb), sha(tb))
	if err != nil {
		t.Fatalf("Put under macOS rename rules: %v", err)
	}
	fi, err := os.Stat(filepath.Join(dir, got.Ref))
	if err != nil || fi.Mode().Perm() != 0o555 {
		t.Fatalf("published entry mode %v (%v), want 0555", fi.Mode().Perm(), err)
	}
	if fi, err := os.Stat(filepath.Join(dir, got.Ref, stagedFile)); err != nil || fi.Mode().Perm() != 0o444 {
		t.Fatalf("record mode %v (%v), want 0444", fi.Mode().Perm(), err)
	}
	if ents := storeEntries(t, dir); len(ents) != 1 || ents[0] != got.Ref {
		t.Fatalf("store holds %v (no temp entries may remain)", ents)
	}
	if _, tree, err := st.Get(got.Ref); err != nil {
		t.Fatal(err)
	} else if td, _ := TreeDigest(tree); td != got.TreeDigest {
		t.Fatal("published tree does not match its record")
	}
}
