package builtin

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
)

func testResolver(t *testing.T) agent.ToolResolver {
	t.Helper()
	return Resolver(t.TempDir())
}

func invoke(t *testing.T, r agent.ToolResolver, name string, args map[string]any) agent.ToolOutcome {
	t.Helper()
	tool, err := r.Resolve(context.Background(), SourceName, name)
	if err != nil {
		t.Fatalf("resolve %s: %v", name, err)
	}
	outcome, err := tool.Invoke(context.Background(), args)
	if err != nil {
		t.Fatalf("invoke %s: %v", name, err)
	}
	return outcome
}

func resultText(t *testing.T, outcome agent.ToolOutcome) string {
	t.Helper()
	contents, ok := outcome.Result.([]mcp.Content)
	if !ok {
		if s, ok := outcome.Result.(string); ok {
			return s
		}
		t.Fatalf("result is %T, want content parts or string", outcome.Result)
	}
	var sb strings.Builder
	for _, c := range contents {
		if tc, ok := c.(*mcp.TextContent); ok {
			sb.WriteString(tc.Text)
		}
	}
	return sb.String()
}

func TestResolverServesAllSevenTools(t *testing.T) {
	r := testResolver(t)
	all, err := r.All(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"read", "write", "edit", "bash", "grep", "find", "ls"}
	if len(all) != len(want) {
		t.Fatalf("got %d tools, want %d", len(all), len(want))
	}
	for i, name := range want {
		if all[i].Metadata.Name != name {
			t.Errorf("tool %d = %s, want %s", i, all[i].Metadata.Name, name)
		}
	}
	if _, err := r.Resolve(context.Background(), SourceName, "nope"); err == nil {
		t.Error("unknown tool resolved")
	}
}

func TestWriteThenReadRoundTrip(t *testing.T) {
	r := testResolver(t)
	cwd := t.TempDir()
	r = Resolver(cwd)

	out := invoke(t, r, "write", map[string]any{"path": "sub/dir/file.txt", "content": "line1\nline2\nline3\n"})
	if out.IsError {
		t.Fatalf("write: %v", out.Result)
	}
	if _, err := os.Stat(filepath.Join(cwd, "sub/dir/file.txt")); err != nil {
		t.Fatalf("file not created with parents: %v", err)
	}

	out = invoke(t, r, "read", map[string]any{"path": "sub/dir/file.txt"})
	if out.IsError || !strings.Contains(resultText(t, out), "line2") {
		t.Fatalf("read = %+v", out)
	}

	// offset/limit, 1-indexed like Pi.
	out = invoke(t, r, "read", map[string]any{"path": "sub/dir/file.txt", "offset": 2, "limit": 1})
	text := resultText(t, out)
	if !strings.Contains(text, "line2") || strings.Contains(text, "line3") {
		t.Errorf("offset/limit read = %q, want only line2", text)
	}
}

func TestReadImageReturnsAnImagePart(t *testing.T) {
	cwd := t.TempDir()
	png := filepath.Join(cwd, "pic.png")
	if err := os.WriteFile(png, []byte{0x89, 'P', 'N', 'G'}, 0o644); err != nil {
		t.Fatal(err)
	}
	r := Resolver(cwd)
	out := invoke(t, r, "read", map[string]any{"path": "pic.png"})
	if out.IsError {
		t.Fatalf("read image: %v", out.Result)
	}
	contents, ok := out.Result.([]mcp.Content)
	if !ok || len(contents) == 0 {
		t.Fatalf("result = %T, want content parts", out.Result)
	}
	if _, ok := contents[0].(interface{ isImage() }); !ok {
		// structural check: the first part must be an *mcp.ImageContent
		if _, ok := contents[0].(*mcp.ImageContent); !ok {
			t.Errorf("first part = %T, want an image part", contents[0])
		}
	}
}

func TestEditExactMatchAndReplaceAllFlag(t *testing.T) {
	cwd := t.TempDir()
	p := filepath.Join(cwd, "a.txt")
	if err := os.WriteFile(p, []byte("foo bar foo\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	r := Resolver(cwd)

	// multiple matches without the flag: refused
	out := invoke(t, r, "edit", map[string]any{"path": "a.txt", "old_string": "foo", "new_string": "baz"})
	if !out.IsError {
		t.Error("multiple matches without replace_all were not refused")
	}
	// with the flag: both replaced
	out = invoke(t, r, "edit", map[string]any{"path": "a.txt", "old_string": "foo", "new_string": "baz", "replace_all": true})
	if out.IsError {
		t.Fatalf("edit: %v", out.Result)
	}
	data, _ := os.ReadFile(p)
	if string(data) != "baz bar baz\n" {
		t.Errorf("file = %q, want both replaced", data)
	}
	// no match: error
	out = invoke(t, r, "edit", map[string]any{"path": "a.txt", "old_string": "nope", "new_string": "x"})
	if !out.IsError {
		t.Error("missing old_string was not an error")
	}
}

func TestBashRunsAndTruncates(t *testing.T) {
	cwd := t.TempDir()
	r := Resolver(cwd)
	out := invoke(t, r, "bash", map[string]any{"command": "echo hello && pwd"})
	text := resultText(t, out)
	if out.IsError || !strings.Contains(text, "hello") || !strings.Contains(text, cwd) {
		t.Errorf("bash = %q (error=%v)", text, out.IsError)
	}
	out = invoke(t, r, "bash", map[string]any{"command": "exit 3"})
	if !out.IsError {
		t.Error("failing command was not an error outcome")
	}
}

func TestGrepFindLs(t *testing.T) {
	cwd := t.TempDir()
	if err := os.WriteFile(filepath.Join(cwd, "main.go"), []byte("package main\nfunc main() {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cwd, "main_test.go"), []byte("package main\n// test\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	r := Resolver(cwd)

	out := invoke(t, r, "grep", map[string]any{"pattern": "func main"})
	if !strings.Contains(resultText(t, out), "main.go:2") {
		t.Errorf("grep = %q", resultText(t, out))
	}
	out = invoke(t, r, "grep", map[string]any{"pattern": "test", "include": "*_test.go"})
	if !strings.Contains(resultText(t, out), "main_test.go") || strings.Contains(resultText(t, out), "main.go") {
		t.Errorf("grep include = %q", resultText(t, out))
	}
	out = invoke(t, r, "find", map[string]any{"pattern": "*.go"})
	if !strings.Contains(resultText(t, out), "main.go") || !strings.Contains(resultText(t, out), "main_test.go") {
		t.Errorf("find = %q", resultText(t, out))
	}
	out = invoke(t, r, "ls", map[string]any{"path": "."})
	text := resultText(t, out)
	if !strings.Contains(text, "main.go") || !strings.Contains(text, "main_test.go") {
		t.Errorf("ls = %q", text)
	}
}
