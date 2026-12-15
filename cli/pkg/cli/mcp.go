package cli

import (
	"fmt"
	"os"
	"os/exec"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// mcpTransport builds the transport for one MCP server entry: a local command
// spoken to over stdio, or nil for the URL entry, where MCPServerSource builds the
// streamable HTTP transport itself. An entry naming both or neither is a
// config error.
func mcpTransport(s MCPServer) (mcp.Transport, error) {
	if s.Command != "" && s.URL != "" {
		return nil, fmt.Errorf("MCP server %s names both url and command", s.Name)
	}
	if s.Command == "" {
		return nil, nil
	}
	cmd := exec.Command(s.Command, s.Args...)
	if len(s.Env) > 0 {
		// The child inherits the CLI's environment, plus the entry's own.
		env := append([]string(nil), os.Environ()...)
		for k, v := range s.Env {
			env = append(env, k+"="+v)
		}
		cmd.Env = env
	}
	return &mcp.CommandTransport{Command: cmd}, nil
}
