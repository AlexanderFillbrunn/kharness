package builtin

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

// editTool mirrors Pi's edit tool: exact text replacement of old_string with
// new_string. With replace_all unset, more than one match is an error; with
// replace_all set, every match is replaced.
func editTool(cwd string) (*agent.Tool, func(ctx context.Context, args any) (agent.ToolOutcome, error)) {
	decl := &agent.Tool{
		Name:        "edit",
		Description: "Make precise file edits with exact text replacement. old_string must match exactly; with multiple matches it fails unless replace_all is set.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"path":        map[string]any{"type": "string", "description": "Path to the file to edit (relative or absolute)"},
				"old_string":  map[string]any{"type": "string", "description": "Exact text to replace"},
				"new_string":  map[string]any{"type": "string", "description": "Replacement text"},
				"replace_all": map[string]any{"type": "boolean", "description": "Replace every match instead of failing on multiple matches"},
			},
			"required": []any{"path", "old_string", "new_string"},
		},
	}
	invoke := func(ctx context.Context, args any) (agent.ToolOutcome, error) {
		path, _ := argString(args, "path")
		oldStr, _ := argString(args, "old_string")
		newStr, _ := argString(args, "new_string")
		replaceAll, _ := argBool(args, "replace_all")
		if path == "" {
			return agent.ToolOutcome{Result: "no path given", IsError: true}, nil
		}
		abs := resolveToCwd(path, cwd)
		data, err := os.ReadFile(abs)
		if err != nil {
			return agent.ToolOutcome{Result: fmt.Sprintf("could not read %s: %s", path, err), IsError: true}, nil
		}
		content := string(data)
		count := strings.Count(content, oldStr)
		if count == 0 {
			return agent.ToolOutcome{Result: fmt.Sprintf("old_string not found in %s", path), IsError: true}, nil
		}
		if count > 1 && !replaceAll {
			return agent.ToolOutcome{Result: fmt.Sprintf("old_string found %d times in %s; set replace_all to replace every match, or make old_string more specific", count, path), IsError: true}, nil
		}
		if err := os.WriteFile(abs, []byte(strings.ReplaceAll(content, oldStr, newStr)), 0o644); err != nil {
			return agent.ToolOutcome{Result: fmt.Sprintf("could not write %s: %s", path, err), IsError: true}, nil
		}
		return agent.ToolOutcome{Result: []mcp.Content{&mcp.TextContent{
			Text: fmt.Sprintf("Edited %s: replaced %d occurrence(s)", path, count),
		}}}, nil
	}
	decl.Dispatcher = common.BindToolController(func(ctx context.Context, _ string, args any) (agent.ToolOutcome, error) {
		return invoke(ctx, args)
	}, decl.Name)
	return decl, invoke
}
