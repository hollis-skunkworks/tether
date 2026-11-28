package seats

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// http and sse servers pass through in ACP's shape; stdio keeps its own.
func TestMCPServersHTTPAndStdio(t *testing.T) {
	dir := t.TempDir()
	cfg := `{"mcpServers":{
	  "suite":{"type":"http","url":"http://127.0.0.1:8112/audio-suite","headers":{"X-Key":"k"}},
	  "events":{"type":"sse","url":"http://127.0.0.1:9/sse"},
	  "local":{"command":"/bin/tool","args":["mcp"],"env":{"A":"1"}}}}`
	if err := os.WriteFile(filepath.Join(dir, ".mcp.json"), []byte(cfg), 0o644); err != nil {
		t.Fatal(err)
	}
	s := Seat{Dir: dir}
	s.MCPConfig = ".mcp.json"
	got, err := s.MCPServers()
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(got)
	for _, want := range []string{
		`{"type":"sse","name":"events","url":"http://127.0.0.1:9/sse","headers":[]}`,
		`{"name":"local","command":"/bin/tool","args":["mcp"],"env":[{"name":"A","value":"1"}]}`,
		`{"type":"http","name":"suite","url":"http://127.0.0.1:8112/audio-suite","headers":[{"name":"X-Key","value":"k"}]}`,
	} {
		if !strings.Contains(string(b), want) {
			t.Errorf("missing %s in %s", want, b)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, ".mcp.json"), []byte(`{"mcpServers":{"x":{"type":"ws","url":"u"}}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := s.MCPServers(); err == nil {
		t.Error("an unknown transport must be refused")
	}
}
