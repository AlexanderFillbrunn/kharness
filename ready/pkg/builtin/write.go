package builtin

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

// writeTool mirrors Pi's write tool: creates parent directories, overwrites
// an existing file, and reports the outcome as text.
func writeTool(cwd string) (*agent.Tool, func(ctx context.Context, args any) (agent.ToolOutcome, error)) {
	decl := &agent.Tool{
		Name:        "write",
		Description: "Write content to a file. Creates the file if it doesn't exist, overwrites if it does. Automatically creates parent directories.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"path":    map[string]any{"type": "string", "description": "Path to the file to write (relative or absolute)"},
				"content": map[string]any{"type": "string", "description": "Content to write to the file"},
			},
			"required": []any{"path", "content"},
		},
	}
	invoke := func(ctx context.Context, args any) (agent.ToolOutcome, error) {
		path, _ := argString(args, "path")
		content, _ := argString(args, "content")
		if path == "" {
			return agent.ToolOutcome{Result: "no path given", IsError: true}, nil
		}
		abs := resolveToCwd(path, cwd)
		if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
			return agent.ToolOutcome{Result: fmt.Sprintf("could not create directories: %s", err), IsError: true}, nil
		}
		if err := os.WriteFile(abs, []byte(content), 0o644); err != nil {
			return agent.ToolOutcome{Result: fmt.Sprintf("could not write %s: %s", path, err), IsError: true}, nil
		}
		return agent.ToolOutcome{Result: []mcp.Content{&mcp.TextContent{Text: fmt.Sprintf("Successfully wrote to %s", path)}}}, nil
	}
	decl.Dispatcher = common.BindToolController(func(ctx context.Context, _ string, args any) (agent.ToolOutcome, error) {
		return invoke(ctx, args)
	}, decl.Name)
	return decl, invoke
}
