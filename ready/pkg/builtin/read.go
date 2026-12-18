package builtin

import (
	"context"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fmt"
	"os"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
)

// Truncation caps, ported from Pi's truncate.ts.
const (
	defaultMaxLines = 2000
	defaultMaxBytes = 50 * 1024 // 50KB
)

// readTool mirrors Pi's read tool: text files are truncated to maxLines or
// maxBytes (whichever is hit first) and read with 1-indexed offset/limit;
// images are returned as an image content part, which the agent's media
// offload turns into a session-media reference.
func readTool(cwd string) (*agent.Tool, func(ctx context.Context, args any) (agent.ToolOutcome, error)) {
	decl := &agent.Tool{
		Name:        "read",
		Description: `Read the contents of a file. Supports text files and images (jpg, png, gif, webp, bmp). Images are sent as attachments. For text files, output is truncated to 2000 lines or 50KB (whichever is hit first). Use offset/limit for large files. When you need the full file, continue with offset until complete.`,
		Annotations: common.ToolAnnotations{ReadOnlyHint: true},
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"path":   map[string]any{"type": "string", "description": "Path to the file to read (relative or absolute)"},
				"offset": map[string]any{"type": "integer", "description": "Line number to start reading from (1-indexed)"},
				"limit":  map[string]any{"type": "integer", "description": "Number of lines to read"},
			},
			"required": []any{"path"},
		},
	}
	invoke := func(ctx context.Context, args any) (agent.ToolOutcome, error) {
		path, _ := argString(args, "path")
		if path == "" {
			return agent.ToolOutcome{Result: "no path given", IsError: true}, nil
		}
		abs, err := findFile(path, cwd)
		if err != nil {
			return agent.ToolOutcome{Result: err.Error(), IsError: true}, nil
		}
		if isImagePath(abs) {
			data, err := os.ReadFile(abs)
			if err != nil {
				return agent.ToolOutcome{Result: err.Error(), IsError: true}, nil
			}
			return agent.ToolOutcome{Result: []mcp.Content{
				&mcp.ImageContent{Data: data, MIMEType: imageMimeType(abs)},
				&mcp.TextContent{Text: fmt.Sprintf("Read image %s (%d bytes)", path, len(data))},
			}}, nil
		}
		offset, _ := argInt(args, "offset")
		limit, _ := argInt(args, "limit")
		content, truncated, err := readTextFile(abs, offset, limit)
		if err != nil {
			return agent.ToolOutcome{Result: err.Error(), IsError: true}, nil
		}
		header := fmt.Sprintf("Read %s", path)
		if truncated {
			header += fmt.Sprintf(" (truncated to %d lines / %dKB)", defaultMaxLines, defaultMaxBytes/1024)
		}
		return agent.ToolOutcome{Result: []mcp.Content{&mcp.TextContent{Text: header + "\n" + content}}}, nil
	}
	decl.Dispatcher = common.BindToolController(func(ctx context.Context, _ string, args any) (agent.ToolOutcome, error) {
		return invoke(ctx, args)
	}, decl.Name)
	return decl, invoke
}

// readTextFile reads up to limit lines starting at the 1-indexed offset,
// stopping at the truncation caps. It reports whether the caps cut the file.
func readTextFile(abs string, offset, limit int) (string, bool, error) {
	data, err := os.ReadFile(abs)
	if err != nil {
		return "", false, err
	}
	lines := strings.Split(string(data), "\n")
	if offset > 0 {
		if offset > len(lines) {
			return "", false, nil
		}
		lines = lines[offset-1:]
	}
	truncated := false
	if limit > 0 && len(lines) > limit {
		lines = lines[:limit]
		truncated = true
	}
	if len(lines) > defaultMaxLines {
		lines = lines[:defaultMaxLines]
		truncated = true
	}
	out := strings.Join(lines, "\n")
	if len(out) > defaultMaxBytes {
		out = out[:defaultMaxBytes]
		truncated = true
	}
	return out, truncated, nil
}

func argString(args any, key string) (string, bool) {
	m, ok := args.(map[string]any)
	if !ok {
		return "", false
	}
	s, ok := m[key].(string)
	return s, ok
}

func argInt(args any, key string) (int, bool) {
	m, ok := args.(map[string]any)
	if !ok {
		return 0, false
	}
	switch v := m[key].(type) {
	case float64:
		return int(v), true
	case int:
		return v, true
	}
	return 0, false
}

func argBool(args any, key string) (bool, bool) {
	m, ok := args.(map[string]any)
	if !ok {
		return false, false
	}
	b, ok := m[key].(bool)
	return b, ok
}
