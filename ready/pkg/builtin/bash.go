package builtin

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

// bashMaxOutputBytes caps the captured output, Pi's bash truncation.
const bashMaxOutputBytes = 50 * 1024

// bashTool mirrors Pi's bash tool: run a shell command in cwd with a timeout,
// capture stdout+stderr, truncate the output.
func bashTool(cwd string) (*agent.Tool, func(ctx context.Context, args any) (agent.ToolOutcome, error)) {
	decl := &agent.Tool{
		Name:        "bash",
		Description: "Execute a shell command. Use for running tests, builds, git, etc. Output is truncated to 50KB.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"command": map[string]any{"type": "string", "description": "The shell command to execute"},
				"timeout": map[string]any{"type": "number", "description": "Timeout in seconds (default 60)"},
			},
			"required": []any{"command"},
		},
	}
	invoke := func(ctx context.Context, args any) (agent.ToolOutcome, error) {
		command, _ := argString(args, "command")
		if command == "" {
			return agent.ToolOutcome{Result: "no command given", IsError: true}, nil
		}
		timeoutSecs, _ := argInt(args, "timeout")
		if timeoutSecs <= 0 {
			timeoutSecs = 60
		}
		runCtx, cancel := context.WithTimeout(ctx, time.Duration(timeoutSecs)*time.Second)
		defer cancel()
		cmd := exec.CommandContext(runCtx, "sh", "-c", command)
		cmd.Dir = cwd
		var out bytes.Buffer
		cmd.Stdout = &out
		cmd.Stderr = &out
		err := cmd.Run()
		output := out.String()
		truncated := false
		if len(output) > bashMaxOutputBytes {
			output = output[:bashMaxOutputBytes]
			truncated = true
		}
		if truncated {
			output += "\n... (output truncated)"
		}
		if runCtx.Err() == context.DeadlineExceeded {
			return agent.ToolOutcome{Result: []mcp.Content{&mcp.TextContent{
				Text: fmt.Sprintf("Command timed out after %ds\n%s", timeoutSecs, output),
			}}, IsError: true}, nil
		}
		if err != nil {
			return agent.ToolOutcome{Result: []mcp.Content{&mcp.TextContent{
				Text: fmt.Sprintf("Command failed: %s\n%s", err, output),
			}}, IsError: true}, nil
		}
		return agent.ToolOutcome{Result: []mcp.Content{&mcp.TextContent{Text: output}}}, nil
	}
	decl.Dispatcher = common.BindToolController(func(ctx context.Context, _ string, args any) (agent.ToolOutcome, error) {
		return invoke(ctx, args)
	}, decl.Name)
	return decl, invoke
}
