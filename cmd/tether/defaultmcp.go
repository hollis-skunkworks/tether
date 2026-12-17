package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

// A created agent gets its tools from the host's default MCP set (settings default_mcp,
// .mcp.json shape). Commands and credentials are per machine, so the operator supplies the
// set on each host; a template only narrows it by server name (template "mcp").

const seatMCPConfig = ".mcp.json"

type mcpSet map[string]json.RawMessage

func loadDefaultMCP(path string) (mcpSet, error) {
	if path == "" {
		return nil, nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("default_mcp: %w", err)
	}
	var f struct {
		Servers mcpSet `json:"mcpServers"`
	}
	if err = json.Unmarshal(b, &f); err != nil {
		return nil, fmt.Errorf("default_mcp: %w", err)
	}
	if len(f.Servers) == 0 {
		return nil, fmt.Errorf("default_mcp: %s names no mcpServers", path)
	}
	return f.Servers, nil
}

// file renders the set, narrowed to names when the template lists any. A name the host does
// not have is left out: the catalog is shared between machines with different tools.
func (s mcpSet) file(names []string) []byte {
	out := mcpSet{}
	for n, v := range s {
		if len(names) == 0 {
			out[n] = v
		}
	}
	for _, n := range names {
		if v, ok := s[n]; ok {
			out[n] = v
		}
	}
	b, _ := json.MarshalIndent(map[string]any{"mcpServers": out}, "", "  ")
	return b
}

// backfillMCP gives agents created before the default set existed (strict, with no tools) the
// set their template selects. An agent that already names an MCP config is left alone.
func backfillMCP(root string, set mcpSet, roles map[string]template) error {
	if set == nil {
		return nil
	}
	for _, row := range listInstallations(root) {
		if row.Removed {
			continue
		}
		dir := filepath.Join(root, row.Workspace)
		_, launch, _ := readInstallation(dir, row.Workspace, false)
		if launch == nil || launch["mcp_config"] != nil {
			continue
		}
		var lock struct{ Definition string }
		_ = json.Unmarshal(metadata(filepath.Join(dir, "seat.lock")), &lock)
		if err := os.WriteFile(filepath.Join(dir, seatMCPConfig), set.file(roles[lock.Definition].MCP), 0600); err != nil {
			return err
		}
		launch["mcp_config"] = seatMCPConfig
		b, _ := json.MarshalIndent(launch, "", "  ")
		if err := replaceLaunch(dir, b); err != nil {
			return err
		}
	}
	return nil
}
