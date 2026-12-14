package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// scriptedResponses serves the Responses API, popping one scripted reply per
// request, so a run can be driven through several turns: a tool call, then a
// final answer.
func scriptedResponses(t *testing.T, replies ...[]string) *httptest.Server {
	t.Helper()
	var mu sync.Mutex
	i := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/responses" {
			t.Errorf("path = %s, want /responses", r.URL.Path)
		}
		mu.Lock()
		if i >= len(replies) {
			mu.Unlock()
			http.Error(w, "no scripted reply left", http.StatusInternalServerError)
			return
		}
		reply := replies[i]
		i++
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		for _, chunk := range reply {
			io.WriteString(w, chunk)
		}
	}))
	t.Cleanup(server.Close)
	return server
}

// sseToolCall is one Responses API reply containing a single function call.
func sseToolCall(callID, name, argsJSON string) []string {
	return []string{
		fmt.Sprintf("data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\",\"call_id\":%q,\"name\":%q,\"arguments\":%q}}\n\n", callID, name, argsJSON),
		`data: {"type":"response.completed","response":{"id":"resp_1","model":"mock","status":"completed","output":[],"usage":{"input_tokens":50,"output_tokens":10}}}` + "\n\n",
		"data: [DONE]\n\n",
	}
}

// sseText is one Responses API reply containing only text.
func sseText(id, text string) []string {
	return []string{
		fmt.Sprintf("data: {\"type\":\"response.output_text.delta\",\"delta\":%q}\n\n", text),
		fmt.Sprintf("data: {\"type\":\"response.completed\",\"response\":{\"id\":%q,\"model\":\"mock\",\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":80,\"output_tokens\":6}}}\n\n", id),
		"data: [DONE]\n\n",
	}
}

// mockMCPServer serves one echo tool over streamable HTTP with the official
// go-sdk, recording the texts it was called with and the bearer tokens seen.
func mockMCPServer(t *testing.T) (url string, calls func() []string, auths func() []string) {
	t.Helper()
	srv := mcp.NewServer(&mcp.Implementation{Name: "mock-mcp", Version: "0"}, nil)
	var mu sync.Mutex
	var texts, tokens []string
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
		text := fmt.Sprint(args["text"])
		mu.Lock()
		texts = append(texts, text)
		mu.Unlock()
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "echo: " + text}}}, nil
	})
	handler := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, nil)
	httpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		tokens = append(tokens, r.Header.Get("Authorization"))
		mu.Unlock()
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(httpSrv.Close)
	return httpSrv.URL,
		func() []string { mu.Lock(); defer mu.Unlock(); return append([]string(nil), texts...) },
		func() []string { mu.Lock(); defer mu.Unlock(); return append([]string(nil), tokens...) }
}

// mockA2A is a fake A2A agent: an agent card with one skill and a JSON-RPC
// endpoint recording the calls and bearer tokens it saw.
type mockA2A struct {
	url   string
	mu    sync.Mutex
	calls []string
	sends []map[string]any
	auths []string
}

func newMockA2A(t *testing.T) *mockA2A {
	t.Helper()
	m := &mockA2A{}
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		m.auths = append(m.auths, r.Header.Get("Authorization"))
		m.mu.Unlock()
		if r.Method == http.MethodGet && r.URL.Path == "/.well-known/agent-card.json" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name": "remote", "description": "a remote agent",
				"url": m.url,
				"skills": []any{map[string]any{
					"id": "research", "name": "Research", "description": "researches a topic",
				}},
			})
			return
		}
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var params map[string]any
		_ = json.Unmarshal(req.Params, &params)
		m.mu.Lock()
		m.calls = append(m.calls, req.Method)
		if msg, ok := params["message"].(map[string]any); ok {
			m.sends = append(m.sends, msg)
		}
		m.mu.Unlock()
		result := any(map[string]any{})
		if req.Method == "message/send" {
			result = map[string]any{
				"kind": "task", "id": "srv-task-1", "contextId": "ctx-1",
				"status": map[string]any{"state": "submitted"},
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result})
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	m.url = server.URL
	return m
}

func (m *mockA2A) callsSeen() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.calls...)
}

func (m *mockA2A) sendBodies() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []string
	for _, s := range m.sends {
		b, _ := json.Marshal(s)
		out = append(out, string(b))
	}
	return out
}

func (m *mockA2A) authsSeen() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.auths...)
}

// writeE2EConfig writes an agent file and a CLI config pointing the e2e model
// at the mock LLM and adding the given extra CLI config lines.
func writeE2EConfig(t *testing.T, llmURL, extraCLI string) (agentPath, cliPath string) {
	t.Helper()
	dir := t.TempDir()
	agentPath = filepath.Join(dir, "agent.yaml")
	cliPath = filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(agentPath, []byte("name: e2e\nmodel: e2e/mock\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	cliCfg := fmt.Sprintf("model_sources:\n  apis:\n    e2e:\n      api: openai-responses\n      base_url: %s\n  models:\n    e2e/mock:\n      api: e2e\n%s", llmURL, extraCLI)
	if err := os.WriteFile(cliPath, []byte(cliCfg), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("E2E_API_KEY", "e2e-key")
	return agentPath, cliPath
}

// TestE2EMCPToolCallEndToEnd: the model calls a prefixed MCP tool, the call
// reaches the mock MCP server over streamable HTTP with the env-resolved
// bearer token, and the run renders the call and its result.
func TestE2EMCPToolCallEndToEnd(t *testing.T) {
	mcpURL, mcpCalls, mcpAuths := mockMCPServer(t)
	llm := scriptedResponses(t,
		sseToolCall("call_1", "mcp_echo", `{"text":"hello mcp"}`),
		sseText("resp_2", "the echo tool replied"),
	)
	agentPath, cliPath := writeE2EConfig(t, llm.URL, fmt.Sprintf("mcp_servers:\n  - name: mock\n    url: %s\n    prefix: mcp_\n    auth_key: mcp_token\n", mcpURL))
	t.Setenv("MCP_TOKEN", "mcp-secret")

	var stdout, stderr bytes.Buffer
	code := Run(context.Background(), []string{"-c", agentPath, "--cli-config", cliPath, "--mode", "full", "use the echo tool"}, &stdout, &stderr)
	if code != ExitOK {
		t.Fatalf("exit = %d, stderr = %s", code, stderr.String())
	}
	if calls := mcpCalls(); len(calls) != 1 || calls[0] != "hello mcp" {
		t.Errorf("mcp calls = %v, want [hello mcp]", calls)
	}
	foundAuth := false
	for _, a := range mcpAuths() {
		if a == "Bearer mcp-secret" {
			foundAuth = true
		}
	}
	if !foundAuth {
		t.Errorf("mcp server saw no Bearer mcp-secret, auths = %v", mcpAuths())
	}
	out := stdout.String()
	for _, want := range []string{"tool call: mcp_echo", "echo: hello mcp", "assistant: the echo tool replied"} {
		if !strings.Contains(out, want) {
			t.Errorf("full output missing %q: %q", want, out)
		}
	}
}

// TestE2EA2ATaskLaunchEndToEnd: the model starts the remote A2A agent's skill
// as a task, the launch reaches the mock A2A server as a message/send with
// the env-resolved bearer token, and the run renders the launch and the final
// answer.
func TestE2EA2ATaskLaunchEndToEnd(t *testing.T) {
	a2a := newMockA2A(t)
	llm := scriptedResponses(t,
		sseToolCall("call_1", "research", `{"args":{"topic":"kubernetes"}}`),
		sseText("resp_2", "research task started"),
	)
	agentPath, cliPath := writeE2EConfig(t, llm.URL, fmt.Sprintf("a2a_agents:\n  - name: remote\n    base_url: %s\n    auth_key: a2a_token\n", a2a.url))
	t.Setenv("A2A_TOKEN", "a2a-secret")

	var stdout, stderr bytes.Buffer
	code := Run(context.Background(), []string{"-c", agentPath, "--cli-config", cliPath, "--mode", "full", "start a research task"}, &stdout, &stderr)
	if code != ExitOK {
		t.Fatalf("exit = %d, stderr = %s", code, stderr.String())
	}
	seenSend := false
	for _, c := range a2a.callsSeen() {
		if c == "message/send" {
			seenSend = true
		}
	}
	if !seenSend {
		t.Errorf("a2a server saw calls %v, want message/send", a2a.callsSeen())
	}
	bodies := a2a.sendBodies()
	if len(bodies) != 1 || !strings.Contains(bodies[0], "kubernetes") {
		t.Errorf("a2a send bodies = %v, want one carrying the topic", bodies)
	}
	foundAuth := false
	for _, a := range a2a.authsSeen() {
		if a == "Bearer a2a-secret" {
			foundAuth = true
		}
	}
	if !foundAuth {
		t.Errorf("a2a server saw no Bearer a2a-secret, auths = %v", a2a.authsSeen())
	}
	if out := stdout.String(); !strings.Contains(out, "assistant: research task started") {
		t.Errorf("full output = %q", out)
	}
}
