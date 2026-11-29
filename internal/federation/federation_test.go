package federation

import (
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func write(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestLoadValidatesAndNeverEchoesTokens(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "to-beta", "secret-to-beta\n")
	write(t, dir, "from-beta", "secret-from-beta\n")
	write(t, dir, "from-gamma", "secret-from-gamma")
	write(t, dir, "to-gamma", "secret-to-gamma")
	write(t, dir, "empty", "  \n")
	path := filepath.Join(dir, "peers.json")

	if p, err := Load(path, "alpha"); err != nil || len(p.Instances()) != 0 {
		t.Fatalf("a missing file is no peers: %v", err)
	}
	if _, err := Load(path, "al@pha"); err == nil {
		t.Fatal("an instance name with @ was accepted")
	}
	good := `{"peers":[{"instance":"beta","url":"http://127.0.0.1:1","send_token_file":"to-beta","accept_token_file":"from-beta"},
		{"instance":"gamma","url":"https://gamma.example:8791/","send_token_file":"to-gamma","accept_token_file":"from-gamma"}]}`
	write(t, dir, "peers.json", good)
	p, err := Load(path, "alpha")
	if err != nil {
		t.Fatal(err)
	}
	if !p.Peer("beta") || !p.Peer("gamma") || p.Peer("alpha") || p.Instance() != "alpha" || p.peers["gamma"].url != "https://gamma.example:8791" {
		t.Fatalf("%+v", p.peers)
	}
	for _, tc := range []struct{ tok, want string }{{"secret-from-beta", "beta"}, {"secret-from-gamma", "gamma"}, {"secret-to-beta", ""}, {"", ""}, {"secret-from-bet", ""}} {
		r := httptest.NewRequest("GET", "/peer/seats", nil)
		if tc.tok != "" {
			r.Header.Set("Authorization", "Bearer "+tc.tok)
		}
		if got, ok := p.Authenticate(r); got != tc.want || ok != (tc.want != "") {
			t.Fatalf("%q: %q %v", tc.tok, got, ok)
		}
	}
	bad := map[string]string{
		"self":         `{"peers":[{"instance":"alpha","url":"http://x:1","send_token_file":"to-beta","accept_token_file":"from-beta"}]}`,
		"twice":        `{"peers":[{"instance":"beta","url":"http://x:1","send_token_file":"to-beta","accept_token_file":"from-beta"},{"instance":"beta","url":"http://x:1","send_token_file":"to-beta","accept_token_file":"from-gamma"}]}`,
		"shared":       `{"peers":[{"instance":"beta","url":"http://x:1","send_token_file":"to-beta","accept_token_file":"from-beta"},{"instance":"gamma","url":"http://x:1","send_token_file":"to-beta","accept_token_file":"from-beta"}]}`,
		"url":          `{"peers":[{"instance":"beta","url":"ftp://x","send_token_file":"to-beta","accept_token_file":"from-beta"}]}`,
		"userinfo":     `{"peers":[{"instance":"beta","url":"http://u:secret-to-beta@x:1","send_token_file":"to-beta","accept_token_file":"from-beta"}]}`,
		"missing":      `{"peers":[{"instance":"beta","url":"http://x:1","send_token_file":"nope","accept_token_file":"from-beta"}]}`,
		"empty token":  `{"peers":[{"instance":"beta","url":"http://x:1","send_token_file":"to-beta","accept_token_file":"empty"}]}`,
		"unknown key":  `{"peers":[{"instance":"beta","url":"http://x:1","token":"secret-to-beta","send_token_file":"to-beta","accept_token_file":"from-beta"}]}`,
		"no accept":    `{"peers":[{"instance":"beta","url":"http://x:1","send_token_file":"to-beta"}]}`,
		"bad instance": `{"peers":[{"instance":"be ta","url":"http://x:1","send_token_file":"to-beta","accept_token_file":"from-beta"}]}`,
	}
	for name, content := range bad {
		write(t, dir, "peers.json", content)
		_, err := Load(path, "alpha")
		if err == nil {
			t.Fatalf("%s: accepted", name)
		}
		if strings.Contains(err.Error(), "secret") {
			t.Fatalf("%s: the error echoes a token: %v", name, err)
		}
	}
}

func TestLoadRefusesOneTokenBothWays(t *testing.T) {
	dir := t.TempDir()
	write(t, dir, "both", "secret-both-ways\n")
	write(t, dir, "copy", "secret-both-ways")
	write(t, dir, "from-beta", "secret-from-beta")
	path := filepath.Join(dir, "peers.json")
	for name, files := range map[string][2]string{
		"same file":           {"both", "both"},
		"same file, two ways": {"both", filepath.Join(dir, "both")},
		"same token":          {"both", "copy"},
	} {
		write(t, dir, "peers.json", `{"peers":[{"instance":"beta","url":"http://x:1","send_token_file":"`+files[0]+`","accept_token_file":"`+files[1]+`"}]}`)
		_, err := Load(path, "alpha")
		if err == nil || !strings.Contains(err.Error(), "holds the same token as") {
			t.Fatalf("%s: %v", name, err)
		}
		if strings.Contains(err.Error(), "secret") {
			t.Fatalf("%s: the error echoes the token: %v", name, err)
		}
	}
	write(t, dir, "peers.json", `{"peers":[{"instance":"beta","url":"http://x:1","send_token_file":"both","accept_token_file":"from-beta"}]}`)
	if _, err := Load(path, "alpha"); err != nil {
		t.Fatal(err)
	}
}

// A token may appear once in the whole file, whatever its role: otherwise whoever holds it could
// authenticate as another peer (beta sending the token alpha accepts from gamma speaks as gamma).
func TestLoadRefusesATokenUsedTwiceAcrossPeers(t *testing.T) {
	dir := t.TempDir()
	for name, tok := range map[string]string{"to-beta": "secret-1", "from-beta": "secret-2", "to-gamma": "secret-3", "from-gamma": "secret-4", "copy-of-to-beta": "secret-1"} {
		write(t, dir, name, tok+"\n")
	}
	path := filepath.Join(dir, "peers.json")
	peers := func(bs, ba, gs, ga string) string {
		return `{"peers":[{"instance":"beta","url":"http://b:1","send_token_file":"` + bs + `","accept_token_file":"` + ba + `"},` +
			`{"instance":"gamma","url":"http://g:1","send_token_file":"` + gs + `","accept_token_file":"` + ga + `"}]}`
	}
	write(t, dir, "peers.json", peers("to-beta", "from-beta", "to-gamma", "from-gamma"))
	if _, err := Load(path, "alpha"); err != nil {
		t.Fatalf("distinct tokens: %v", err)
	}
	cases := map[string]struct{ file, want string }{
		"send(beta) == accept(gamma)":            {peers("to-beta", "from-beta", "to-gamma", "to-beta"), `peer "gamma" accept_token_file (to-beta) holds the same token as peer "beta" send_token_file (to-beta)`},
		"send(beta) == accept(gamma), two files": {peers("to-beta", "from-beta", "to-gamma", "copy-of-to-beta"), `peer "gamma" accept_token_file (copy-of-to-beta) holds the same token as peer "beta" send_token_file (to-beta)`},
		"send(beta) == send(gamma)":              {peers("to-beta", "from-beta", "to-beta", "from-gamma"), `peer "gamma" send_token_file (to-beta) holds the same token as peer "beta" send_token_file (to-beta)`},
		"accept(beta) == accept(gamma)":          {peers("to-beta", "from-beta", "to-gamma", "from-beta"), `peer "gamma" accept_token_file (from-beta) holds the same token as peer "beta" accept_token_file (from-beta)`},
		"accept(beta) == send(gamma)":            {peers("to-beta", "from-beta", "from-beta", "from-gamma"), `peer "gamma" send_token_file (from-beta) holds the same token as peer "beta" accept_token_file (from-beta)`},
	}
	for name, c := range cases {
		write(t, dir, "peers.json", c.file)
		_, err := Load(path, "alpha")
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Fatalf("%s: %v", name, err)
		}
		if strings.Contains(err.Error(), "secret") {
			t.Fatalf("%s: the error echoes a token: %v", name, err)
		}
	}
}
