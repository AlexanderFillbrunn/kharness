package builtin

import (
	"context"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
)

// Search caps, ported from Pi: grep truncates to 100 matches / 50KB and 500
// chars per line.
const (
	grepDefaultLimit  = 100
	grepMaxLineLength = 500
	searchMaxOutputB  = 50 * 1024
)

// grepTool mirrors Pi's grep tool: regex search over files under path,
// returning matching lines with file and line number, truncated.
func grepTool(cwd string) (*agent.Tool, func(ctx context.Context, args any) (agent.ToolOutcome, error)) {
	decl := &agent.Tool{
		Name:        "grep",
		Description: `Search file contents for a pattern. Returns matching lines with file paths and line numbers. Output is truncated to 100 matches or 50KB (whichever is hit first). Long lines are truncated to 500 chars.`,
		Annotations: common.ToolAnnotations{ReadOnlyHint: true},
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"pattern": map[string]any{"type": "string", "description": "Regex pattern to search for"},
				"path":    map[string]any{"type": "string", "description": "File or directory to search in (relative or absolute, default: cwd)"},
				"include": map[string]any{"type": "string", "description": "Glob to include files (e.g. '*.go')"},
				"limit":   map[string]any{"type": "integer", "description": "Max matches to return (default 100)"},
			},
			"required": []any{"pattern"},
		},
	}
	invoke := func(ctx context.Context, args any) (agent.ToolOutcome, error) {
		pattern, _ := argString(args, "pattern")
		if pattern == "" {
			return agent.ToolOutcome{Result: "no pattern given", IsError: true}, nil
		}
		re, err := regexp.Compile(pattern)
		if err != nil {
			return agent.ToolOutcome{Result: fmt.Sprintf("invalid pattern: %s", err), IsError: true}, nil
		}
		path, _ := argString(args, "path")
		if path == "" {
			path = "."
		}
		root := resolveToCwd(path, cwd)
		include, _ := argString(args, "include")
		limit, _ := argInt(args, "limit")
		if limit <= 0 {
			limit = grepDefaultLimit
		}
		var out strings.Builder
		matches := 0
		truncated := false
		_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
			if err != nil || matches >= limit {
				if matches >= limit {
					truncated = true
				}
				return fs.SkipAll
			}
			if d.IsDir() || !d.Type().IsRegular() {
				return nil
			}
			if include != "" {
				ok, _ := filepath.Match(include, d.Name())
				if !ok {
					return nil
				}
			}
			data, err := os.ReadFile(p)
			if err != nil {
				return nil
			}
			rel, _ := filepath.Rel(cwd, p)
			for i, line := range strings.Split(string(data), "\n") {
				if !re.MatchString(line) {
					continue
				}
				if matches >= limit {
					truncated = true
					return fs.SkipAll
				}
				matches++
				if len(line) > grepMaxLineLength {
					line = line[:grepMaxLineLength] + "..."
				}
				fmt.Fprintf(&out, "%s:%d:%s\n", rel, i+1, line)
				if out.Len() > searchMaxOutputB {
					truncated = true
					return fs.SkipAll
				}
			}
			return nil
		})
		result := out.String()
		if result == "" {
			result = "No matches found"
		}
		if truncated {
			result += fmt.Sprintf("\n... (truncated to %d matches / %dKB)", limit, searchMaxOutputB/1024)
		}
		return agent.ToolOutcome{Result: []mcp.Content{&mcp.TextContent{Text: result}}}, nil
	}
	decl.Dispatcher = common.BindToolController(func(ctx context.Context, _ string, args any) (agent.ToolOutcome, error) {
		return invoke(ctx, args)
	}, decl.Name)
	return decl, invoke
}

// findTool mirrors Pi's find tool: find files by name pattern under path.
func findTool(cwd string) (*agent.Tool, func(ctx context.Context, args any) (agent.ToolOutcome, error)) {
	decl := &agent.Tool{
		Name:        "find",
		Description: `Find files by name pattern under a directory. Returns matching file paths sorted.`,
		Annotations: common.ToolAnnotations{ReadOnlyHint: true},
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"pattern": map[string]any{"type": "string", "description": "Glob pattern for the file name (e.g. '*.go')"},
				"path":    map[string]any{"type": "string", "description": "Directory to search in (default: cwd)"},
				"limit":   map[string]any{"type": "integer", "description": "Max results (default 100)"},
			},
			"required": []any{"pattern"},
		},
	}
	invoke := func(ctx context.Context, args any) (agent.ToolOutcome, error) {
		pattern, _ := argString(args, "pattern")
		if pattern == "" {
			return agent.ToolOutcome{Result: "no pattern given", IsError: true}, nil
		}
		path, _ := argString(args, "path")
		if path == "" {
			path = "."
		}
		root := resolveToCwd(path, cwd)
		limit, _ := argInt(args, "limit")
		if limit <= 0 {
			limit = 100
		}
		var found []string
		_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
			if err != nil || len(found) >= limit {
				return fs.SkipAll
			}
			if d.IsDir() {
				return nil
			}
			ok, _ := filepath.Match(pattern, d.Name())
			if ok {
				rel, _ := filepath.Rel(cwd, p)
				found = append(found, rel)
			}
			return nil
		})
		sort.Strings(found)
		if len(found) == 0 {
			return agent.ToolOutcome{Result: []mcp.Content{&mcp.TextContent{Text: "No files found"}}}, nil
		}
		return agent.ToolOutcome{Result: []mcp.Content{&mcp.TextContent{Text: strings.Join(found, "\n")}}}, nil
	}
	decl.Dispatcher = common.BindToolController(func(ctx context.Context, _ string, args any) (agent.ToolOutcome, error) {
		return invoke(ctx, args)
	}, decl.Name)
	return decl, invoke
}

// lsTool mirrors Pi's ls tool: list a directory, dirs first, with sizes.
func lsTool(cwd string) (*agent.Tool, func(ctx context.Context, args any) (agent.ToolOutcome, error)) {
	decl := &agent.Tool{
		Name:        "ls",
		Description: `List directory contents. Shows files and directories with sizes, directories first.`,
		Annotations: common.ToolAnnotations{ReadOnlyHint: true},
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"path": map[string]any{"type": "string", "description": "Directory to list (default: cwd)"},
			},
		},
	}
	invoke := func(ctx context.Context, args any) (agent.ToolOutcome, error) {
		path, _ := argString(args, "path")
		if path == "" {
			path = "."
		}
		abs := resolveToCwd(path, cwd)
		entries, err := os.ReadDir(abs)
		if err != nil {
			return agent.ToolOutcome{Result: fmt.Sprintf("could not list %s: %s", path, err), IsError: true}, nil
		}
		type row struct {
			name string
			size string
			dir  bool
		}
		var rows []row
		for _, e := range entries {
			info, err := e.Info()
			if err != nil {
				continue
			}
			size := "-"
			if !e.IsDir() {
				size = fmt.Sprintf("%d", info.Size())
			}
			rows = append(rows, row{name: e.Name(), size: size, dir: e.IsDir()})
		}
		sort.Slice(rows, func(i, j int) bool {
			if rows[i].dir != rows[j].dir {
				return rows[i].dir
			}
			return rows[i].name < rows[j].name
		})
		var out strings.Builder
		for _, r := range rows {
			name := r.name
			if r.dir {
				name += "/"
			}
			fmt.Fprintf(&out, "%-40s %s\n", name, r.size)
		}
		return agent.ToolOutcome{Result: []mcp.Content{&mcp.TextContent{Text: out.String()}}}, nil
	}
	decl.Dispatcher = common.BindToolController(func(ctx context.Context, _ string, args any) (agent.ToolOutcome, error) {
		return invoke(ctx, args)
	}, decl.Name)
	return decl, invoke
}
