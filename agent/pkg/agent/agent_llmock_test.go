package agent

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"fillbrunn.ai/kube-agent/inmeminfra/pkg/inmeminfra"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// TestEndToEndAgainstLLMock runs the real agent loop against a locally spawned
// LLMock server (https://github.com/piyook/llm-mock), an independent
// implementation of the vendor APIs with its own request validation and SSE
// framing. The in-process httptest mocks in agent_e2e_test.go stay the default;
// this test only runs when LLMOCK_BIN points at the llmock CLI
// (node_modules/llmock/bin/llmock.js after `npm install llmock`) and node is
// on PATH (override with LLMOCK_NODE).
//
// One chatgpt-preset server serves both OpenAI wire paths (/chatgpt/chat/
// completions and /chatgpt/responses). The claude preset serves /v1/messages.
// LLMock's gemini preset only emits OpenAI-shaped SSE chunks, so the Gemini
// streaming path stays covered by the in-process mock; here the non-stream
// Response call is exercised against the gemini preset instead.
func TestEndToEndAgainstLLMock(t *testing.T) {
	node, bin := llmockTool(t)

	chatBase := startLLMock(t, node, bin, "/chatgpt/chat/completions", "--model=chatgpt", "--stream=true")
	t.Run("openai-chat", func(t *testing.T) {
		runLLMockSmoke(t, NewOpenAIChat("e2e-key", "gpt-4o", inmeminfra.NewMemMediaStore(), WithBaseURL(chatBase+"/chatgpt")))
	})
	t.Run("openai-responses", func(t *testing.T) {
		runLLMockSmoke(t, NewOpenAIResponses("e2e-key", "gpt-4o", inmeminfra.NewMemMediaStore(), WithBaseURL(chatBase+"/chatgpt")))
	})

	claudeBase := startLLMock(t, node, bin, "/v1/messages", "--model=claude")
	t.Run("anthropic", func(t *testing.T) {
		runLLMockSmoke(t, NewAnthropic("e2e-key", "claude-opus-4-5", inmeminfra.NewMemMediaStore(), WithBaseURL(claudeBase)))
	})

	geminiBase := startLLMock(t, node, bin, "/v1beta/models/gemini-3-pro:generateContent",
		"--model=gemini", "--stream=false", "--endpoint=v1beta/models/gemini-3-pro:generateContent")
	t.Run("gemini", func(t *testing.T) {
		llm := NewGemini("e2e-key", "gemini-3-pro", inmeminfra.NewMemMediaStore(), WithBaseURL(geminiBase))
		resp, err := llm.Response(context.Background(), testTranscript(), &LLMOptions{SystemPrompt: "You are helpful."})
		if err != nil {
			t.Fatalf("Response: %v", err)
		}
		if resp.Content == "" {
			t.Errorf("response content is empty")
		}
	})
}

// llmockTool resolves the node binary and the llmock CLI path from the
// environment, skipping the test when LLMock is not installed.
func llmockTool(t *testing.T) (node, bin string) {
	t.Helper()
	bin = os.Getenv("LLMOCK_BIN")
	if bin == "" {
		t.Skip("LLMOCK_BIN not set; skipping LLMock e2e (npm install llmock, then set LLMOCK_BIN=node_modules/llmock/bin/llmock.js)")
	}
	node = os.Getenv("LLMOCK_NODE")
	if node == "" {
		node = "node"
	}
	return node, bin
}

// startLLMock spawns one LLMock server in foreground mode on a free loopback
// port, waits until probePath answers, and kills the whole process group on
// cleanup. It returns the server's base URL.
func startLLMock(t *testing.T, node, bin, probePath string, args ...string) string {
	t.Helper()

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("free port: %v", err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()

	full := append([]string{bin, "start", "--foreground",
		"--host=127.0.0.1", fmt.Sprintf("--port=%d", port),
		"--admin=false", "--delayMin=0", "--delayMax=0"}, args...)
	cmd := exec.Command(node, full...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Start(); err != nil {
		t.Fatalf("start llmock: %v", err)
	}
	t.Cleanup(func() {
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		_ = cmd.Wait()
	})

	base := fmt.Sprintf("http://127.0.0.1:%d", port)
	deadline := time.Now().Add(30 * time.Second)
	for {
		if cmd.ProcessState != nil && cmd.ProcessState.Exited() {
			t.Fatalf("llmock exited early:\n%s", out.String())
		}
		resp, err := http.Get(base + probePath)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return base
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("llmock not ready on %s%s after 30s:\n%s", base, probePath, out.String())
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// runLLMockSmoke drives one agent run against the given LLM and asserts the
// run completes with a non-empty assistant reply. LLMock answers with plain
// text and no tool call, so the arc closes after a single turn.
func runLLMockSmoke(t *testing.T, llm LLM) {
	t.Helper()

	registry := registryWith(t, "list_pods", func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "2 pending"}}}, nil
	})

	store := inmeminfra.NewMemStore()
	persistor := common.AsSession(testSessionID, store)

	arcID := testArcID
	actor := users.Actor{UserID: "alice", TenantID: "acme"}
	seed := &events.Event{
		SessionID: testSessionID, ID: testArcID, Typ: events.UserMessageEventType, CorrelationID: &arcID,
		Actor: actor, Payload: events.UserMessagePayload{Content: events.TextContent("how many pods are pending?"), Actor: actor},
	}
	if _, err := persistor.Persist(context.Background(), seed); err != nil {
		t.Fatalf("seed: %v", err)
	}
	_, seeded, err := store.GetEventsForSession(context.Background(), testSessionID, common.ReadOptions{After: -1})
	if err != nil {
		t.Fatalf("read seed: %v", err)
	}
	h, err := history.Replay(seeded)
	if err != nil {
		t.Fatalf("replay seed: %v", err)
	}

	agentLoop, err := NewAgentLoop(&AgentConfig{}, WithTools(regTools(t, registry)))
	if err != nil {
		t.Fatalf("NewAgentLoop: %v", err)
	}
	if err := agentLoop.Run(context.Background(), RunOptions{
		LLM:          llm,
		SessionMedia: inmeminfra.NewMemMediaStore(),
		Persistor:    persistor,
		History:      h,
		ArcID:        testArcID,
	}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	_, logged, err := store.GetEventsForSession(context.Background(), testSessionID, common.ReadOptions{After: -1})
	if err != nil {
		t.Fatalf("read log: %v", err)
	}
	var types []events.EventType
	for _, ev := range logged {
		types = append(types, ev.Typ)
	}
	for _, want := range []events.EventType{events.AssistantMessageEventType, events.ArcClosedEventType} {
		if !slicesContains(types, want) {
			t.Errorf("log holds %v, missing %s", types, want)
		}
	}

	replayed, err := history.Replay(logged)
	if err != nil {
		t.Fatalf("replay log: %v", err)
	}
	arc := replayed.Arcs[0]
	if arc.Status() != history.ArcStatusDone {
		t.Errorf("replayed arc is %s, want done", arc.Status())
	}
	if len(arc.Responses) != 1 {
		t.Fatalf("replayed arc holds %d responses, want 1", len(arc.Responses))
	}
	if arc.Responses[0].Content == "" {
		t.Errorf("assistant response content is empty")
	}
}
