package workspace

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"
)

func hexsum(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:])
}

func TestTreeDigestIsCanonical(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "b.txt"), "B", 0o644)
	writeFile(t, filepath.Join(dir, "a", "x.sh"), "X", 0o700)
	writeFile(t, filepath.Join(dir, "a-c"), "C", 0o600)
	symlink(t, "a/x.sh", filepath.Join(dir, "l"))

	// Built by hand from the documented format: sorted bytewise by path ("a" < "a-c" <
	// "a/x.sh" because '-' < '/').
	m := "a\x00d\x00\n" +
		"a-c\x00f\x00" + hexsum("C") + "\n" +
		"a/x.sh\x00x\x00" + hexsum("X") + "\n" +
		"b.txt\x00f\x00" + hexsum("B") + "\n" +
		"l\x00l\x00" + hexsum("a/x.sh") + "\n"
	want := "sha256:" + hexsum(m)
	got, err := TreeDigest(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("digest %s, want %s", got, want)
	}
	if again, _ := TreeDigest(dir); again != got {
		t.Fatal("not deterministic")
	}

	// Same content created in another order and with other write bits: same digest.
	other := t.TempDir()
	symlink(t, "a/x.sh", filepath.Join(other, "l"))
	writeFile(t, filepath.Join(other, "a-c"), "C", 0o444)
	writeFile(t, filepath.Join(other, "b.txt"), "B", 0o600)
	writeFile(t, filepath.Join(other, "a", "x.sh"), "X", 0o555)
	if d, _ := TreeDigest(other); d != want {
		t.Fatalf("reordered tree digest %s, want %s", d, want)
	}

	// The execute bit, content, link targets and empty dirs all count.
	for name, change := range map[string]func(root string){
		"exec bit":    func(r string) { os.Chmod(filepath.Join(r, "b.txt"), 0o755) },
		"content":     func(r string) { os.WriteFile(filepath.Join(r, "b.txt"), []byte("b"), 0o644) },
		"link target": func(r string) { os.Remove(filepath.Join(r, "l")); os.Symlink("b.txt", filepath.Join(r, "l")) },
		"empty dir":   func(r string) { os.Mkdir(filepath.Join(r, "e"), 0o755) },
	} {
		t.Run(name, func(t *testing.T) {
			c := t.TempDir()
			writeFile(t, filepath.Join(c, "b.txt"), "B", 0o644)
			symlink(t, "a/x.sh", filepath.Join(c, "l"))
			before, _ := TreeDigest(c)
			change(c)
			if after, _ := TreeDigest(c); after == before {
				t.Fatal("digest did not change")
			}
		})
	}

	if d, err := TreeDigest(t.TempDir()); err != nil || d != "" {
		t.Fatalf("empty tree: %q %v", d, err)
	}
}
