package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// TestStdioMCPHelperProcess is not a test: with KHARNESS_TEST_MCP_HELPER=1 in
// the environment it turns the test binary into a local MCP server speaking
// stdio, so the e2e test below can point the CLI's command transport at it.
// It exits with os.Exit so the testing framework prints nothing onto the
// protocol stream.
func TestStdioMCPHelperProcess(t *testing.T) {
	if os.Getenv("KHARNESS_TEST_MCP_HELPER") != "1" {
		return
	}
	srv := mcp.NewServer(&mcp.Implementation{Name: "local-helper", Version: "0"}, nil)
	srv.AddTool(&mcp.Tool{
		Name:        "echo",
		Description: "echoes its text argument",
		InputSchema: map[string]any{
			"type":       "object",
			"properties": map[string]any{"text": map[string]any{"type": "string"}},
			"required":   []string{"text"},
		},
	}, func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var args map[string]any
		if err := json.Unmarshal(req.Params.Arguments, &args); err != nil {
			return nil, err
		}
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "echo: " + fmt.Sprint(args["text"])}}}, nil
	})
	if err := srv.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		os.Exit(1)
	}
	os.Exit(0)
}

// TestE2ELocalMCPStdioEndToEnd: an mcp_servers entry with command/args/env
// spawns a local stdio MCP server (this test binary re-executed as the
// helper), the model's call to the source-named tool reaches it over stdio, and
// the run renders the call and the echoed result.
func TestE2ELocalMCPStdioEndToEnd(t *testing.T) {
	llm := scriptedResponses(t,
		sseToolCall("call_1", "local/echo", `{"text":"hello local"}`),
		sseText("resp_2", "local tool replied"),
	)
	agentPath, cliPath := writeE2EConfig(t, llm.URL, fmt.Sprintf(`mcp_servers:
  - name: local
    command: %q
    args: ["-test.run=TestStdioMCPHelperProcess"]
    env:
      KHARNESS_TEST_MCP_HELPER: "1"
    prefix: local_
`, os.Args[0]))

	var stdout, stderr bytes.Buffer
	code := Run(context.Background(), []string{"-c", agentPath, "--cli-config", cliPath, "--mode", "full", "call the local echo"}, &stdout, &stderr)
	if code != ExitOK {
		t.Fatalf("exit = %d, stderr = %s", code, stderr.String())
	}
	out := stdout.String()
	for _, want := range []string{"tool call: local/echo", "echo: hello local", "assistant: local tool replied"} {
		if !strings.Contains(out, want) {
			t.Errorf("full output missing %q: %q", want, out)
		}
	}
}

// TestE2EMCPServerWithBothTransportsIsRefused: an entry naming both url and
// command is a usage error, exit 1.
func TestE2EMCPServerWithBothTransportsIsRefused(t *testing.T) {
	llm := scriptedResponses(t, sseText("resp_1", "unused"))
	agentPath, cliPath := writeE2EConfig(t, llm.URL, "mcp_servers:\n  - name: bad\n    url: http://127.0.0.1:1\n    command: /bin/true\n")

	var stdout, stderr bytes.Buffer
	code := Run(context.Background(), []string{"-c", agentPath, "--cli-config", cliPath, "q"}, &stdout, &stderr)
	if code != ExitUsage || !strings.Contains(stderr.String(), "both url and command") {
		t.Errorf("exit = %d, stderr = %q, want exit %d with a both-transports message", code, stderr.String(), ExitUsage)
	}
}
