package agent

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"fillbrunn.ai/kube-agent/inmeminfra/pkg/inmeminfra"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// TestEndToEndAgainstMockVendor runs the real agent loop against a local mock
// of each vendor API: the SDK client is pointed at the mock by base URL, the
// session log is a real FileStore JSONL, and the mock answers the first turn
// with a tool call and the second with the final text. The assertions read the
// session log back from disk, so the whole path — request encoding, SDK
// transport, tool execution, event recording — is exercised for every LLM
// implementation.
func TestEndToEndAgainstMockVendor(t *testing.T) {
	vendors := []struct {
		name    string
		newLLM  func(baseURL string) LLM
		handler func(t *testing.T, w http.ResponseWriter, r *http.Request, hasToolResult bool)
	}{
		{"openai-chat", func(base string) LLM {
			return NewOpenAI("e2e-key", "gpt-5", inmeminfra.NewMemMediaStore(), WithSDKBaseURL(base))
		}, mockOpenAIChat},
		{"openai-responses", func(base string) LLM {
			return NewOpenAI("e2e-key", "gpt-5", inmeminfra.NewMemMediaStore(), WithSDKBaseURL(base), WithSDKAPI(APIOpenAIResponses))
		}, mockOpenAIResponses},
		{"anthropic", func(base string) LLM {
			return NewAnthropic("e2e-key", "claude-opus-4-5", inmeminfra.NewMemMediaStore(), WithAnthropicBaseURL(base))
		}, mockAnthropic},
		{"gemini", func(base string) LLM {
			return NewGemini("e2e-key", "gemini-3-pro", inmeminfra.NewMemMediaStore(), WithGeminiBaseURL(base))
		}, mockGemini},
	}

	for _, v := range vendors {
		t.Run(v.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				hasToolResult := false
				var probe struct {
					Messages []struct {
						Role string `json:"role"`
					} `json:"messages"`
					Contents []struct {
						Parts []struct {
							FunctionResponse map[string]any `json:"functionResponse"`
						} `json:"parts"`
					} `json:"contents"`
					Input []struct {
						Type string `json:"type"`
					} `json:"input"`
				}
				json.Unmarshal(body, &probe)
				for _, m := range probe.Messages {
					if m.Role == "tool" {
						hasToolResult = true
					}
				}
				for _, c := range probe.Contents {
					for _, p := range c.Parts {
						if p.FunctionResponse != nil {
							hasToolResult = true
						}
					}
				}
				for _, item := range probe.Input {
					if item.Type == "function_call_output" {
						hasToolResult = true
					}
				}
				// Anthropic carries tool results as user blocks.
				if !hasToolResult && (contains(string(body), "tool_result")) {
					hasToolResult = true
				}
				v.handler(t, w, r, hasToolResult)
			}))
			defer server.Close()

			runE2E(t, v.newLLM(server.URL))
		})
	}
}

// runE2E drives one agent run against the given LLM and asserts on the session
// log read back from disk.
func runE2E(t *testing.T, llm LLM) {
	t.Helper()

	registry := registryWith(t, "list_pods", func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "2 pending"}}}, nil
	})

	store, err := common.OpenFile(filepath.Join(t.TempDir(), "session.jsonl"))
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	persistor := &stampingPersistor{EventPersistor: store}

	// Seed the opening user message through the store, so its sequence number
	// comes from the log, then fold the log into the history the run works.
	arcID := testArcID
	actor := users.Actor{UserID: "alice", TenantID: "acme"}
	seed := &events.Event{
		SessionID: testSessionID, ID: testArcID, Typ: events.UserMessageEventType, CorrelationID: &arcID,
		Actor: actor, Payload: events.UserMessagePayload{Content: events.TextContent("how many pods are pending?"), Actor: actor},
	}
	if _, err := persistor.Persist(context.Background(), seed); err != nil {
		t.Fatalf("seed: %v", err)
	}
	seeded, err := store.Events(context.Background())
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	h, err := history.Replay(seeded)
	if err != nil {
		t.Fatalf("replay seed: %v", err)
	}

	agentLoop, err := NewAgentLoop(&AgentConfig{}, registry)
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
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	logged, err := store.Events(context.Background())
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	var types []events.EventType
	for _, ev := range logged {
		types = append(types, ev.Typ)
	}
	for _, want := range []events.EventType{
		events.AssistantMessageEventType, events.ToolCallEventType, events.ToolResultEventType,
		events.AssistantMessageEventType, events.ArcClosedEventType,
	} {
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
	if len(arc.Responses) != 2 {
		t.Fatalf("replayed arc holds %d responses, want 2", len(arc.Responses))
	}
	call := arc.Responses[0].ToolCalls[0]
	if call.Status != history.ToolCallStatusSuccess || call.Result != "2 pending" {
		t.Errorf("call = %s %#v, want SUCCESS with the tool's answer", call.Status, call.Result)
	}
	if arc.Responses[1].Content != "two pods are pending" {
		t.Errorf("final response = %q", arc.Responses[1].Content)
	}
}

func contains(s, sub string) bool {
	return len(s) >= len(sub) && (func() bool {
		for i := 0; i+len(sub) <= len(s); i++ {
			if s[i:i+len(sub)] == sub {
				return true
			}
		}
		return false
	})()
}

// stampingPersistor stamps ID and timestamp on events the way the service
// layer's persistor does, then writes through to the FileStore.
type stampingPersistor struct {
	common.EventPersistor
}

func (p *stampingPersistor) Persist(ctx context.Context, evs ...*events.Event) ([]*events.Event, error) {
	for _, ev := range evs {
		if ev.ID == "" {
			ev.ID = common.NewEventID()
		}
		if ev.Timestamp.IsZero() {
			ev.Timestamp = time.Now()
		}
	}
	return p.EventPersistor.Persist(ctx, evs...)
}

func slicesContains(s []events.EventType, v events.EventType) bool {
	for _, x := range s {
		if x == v {
			return true
		}
	}
	return false
}

// mockOpenAIChat answers the Chat Completions API: SSE on both turns.
func mockOpenAIChat(t *testing.T, w http.ResponseWriter, r *http.Request, hasToolResult bool) {
	t.Helper()
	if r.URL.Path != "/chat/completions" {
		t.Errorf("path = %s, want /chat/completions", r.URL.Path)
	}
	if r.Header.Get("Authorization") != "Bearer e2e-key" {
		t.Errorf("authorization = %q", r.Header.Get("Authorization"))
	}
	w.Header().Set("Content-Type", "text/event-stream")
	if !hasToolResult {
		io.WriteString(w, "data: {\"id\":\"c1\",\"model\":\"gpt-5\",\"choices\":[{\"delta\":{\"content\":\"checking\"},\"finish_reason\":\"\"}]}\n\n")
		io.WriteString(w, "data: {\"id\":\"c1\",\"model\":\"gpt-5\",\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_abc\",\"type\":\"function\",\"function\":{\"name\":\"list_pods\",\"arguments\":\"{\\\"namespace\\\":\\\"kube-system\\\"}\"}}]},\"finish_reason\":\"\"}]}\n\n")
		io.WriteString(w, "data: {\"id\":\"c1\",\"model\":\"gpt-5\",\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n")
		io.WriteString(w, "data: {\"id\":\"c1\",\"model\":\"gpt-5\",\"choices\":[],\"usage\":{\"prompt_tokens\":50,\"completion_tokens\":10}}\n\n")
	} else {
		io.WriteString(w, "data: {\"id\":\"c2\",\"model\":\"gpt-5\",\"choices\":[{\"delta\":{\"content\":\"two pods are pending\"},\"finish_reason\":\"\"}]}\n\n")
		io.WriteString(w, "data: {\"id\":\"c2\",\"model\":\"gpt-5\",\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n")
		io.WriteString(w, "data: {\"id\":\"c2\",\"model\":\"gpt-5\",\"choices\":[],\"usage\":{\"prompt_tokens\":80,\"completion_tokens\":6}}\n\n")
	}
	io.WriteString(w, "data: [DONE]\n\n")
}

// mockOpenAIResponses answers the Responses API: SSE with response.* events.
func mockOpenAIResponses(t *testing.T, w http.ResponseWriter, r *http.Request, hasToolResult bool) {
	t.Helper()
	if r.URL.Path != "/responses" {
		t.Errorf("path = %s, want /responses", r.URL.Path)
	}
	w.Header().Set("Content-Type", "text/event-stream")
	if !hasToolResult {
		io.WriteString(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"checking\"}\n\n")
		io.WriteString(w, "data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\",\"call_id\":\"call_abc\",\"name\":\"list_pods\",\"arguments\":\"{\\\"namespace\\\":\\\"kube-system\\\"}\"}}\n\n")
		io.WriteString(w, "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"model\":\"gpt-5\",\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":50,\"output_tokens\":10}}}\n\n")
	} else {
		io.WriteString(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"two pods are pending\"}\n\n")
		io.WriteString(w, "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_2\",\"model\":\"gpt-5\",\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":80,\"output_tokens\":6}}}\n\n")
	}
	io.WriteString(w, "data: [DONE]\n\n")
}

// mockAnthropic answers the Messages API: SSE with message events.
func mockAnthropic(t *testing.T, w http.ResponseWriter, r *http.Request, hasToolResult bool) {
	t.Helper()
	if r.URL.Path != "/messages" && r.URL.Path != "/v1/messages" {
		t.Errorf("path = %s, want /messages", r.URL.Path)
	}
	w.Header().Set("Content-Type", "text/event-stream")
	io.WriteString(w, "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"model\":\"claude-opus-4-5\",\"usage\":{\"input_tokens\":50}}}\n\n")
	if !hasToolResult {
		io.WriteString(w, "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n")
		io.WriteString(w, "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"checking\"}}\n\n")
		io.WriteString(w, "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_abc\",\"name\":\"list_pods\",\"input\":{}}}\n\n")
		io.WriteString(w, "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"namespace\\\":\\\"kube-system\\\"}\"}}\n\n")
		io.WriteString(w, "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":10}}\n\n")
	} else {
		io.WriteString(w, "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n")
		io.WriteString(w, "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"two pods are pending\"}}\n\n")
		io.WriteString(w, "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":6}}\n\n")
	}
	io.WriteString(w, "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
}

// mockGemini answers generateContent: SSE with candidate chunks.
func mockGemini(t *testing.T, w http.ResponseWriter, r *http.Request, hasToolResult bool) {
	t.Helper()
	if r.URL.Path != "/v1beta/models/gemini-3-pro:streamGenerateContent" || r.URL.RawQuery != "alt=sse" {
		t.Errorf("path/query = %s?%s", r.URL.Path, r.URL.RawQuery)
	}
	w.Header().Set("Content-Type", "text/event-stream")
	if !hasToolResult {
		io.WriteString(w, "data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"checking\"}]}}]}\n\n")
		io.WriteString(w, "data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"functionCall\":{\"name\":\"list_pods\",\"args\":{\"namespace\":\"kube-system\"}}}]},\"finishReason\":\"STOP\"}]}\n\n")
		io.WriteString(w, "data: {\"usageMetadata\":{\"promptTokenCount\":50,\"candidatesTokenCount\":10}}\n\n")
	} else {
		io.WriteString(w, "data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"two pods are pending\"}]},\"finishReason\":\"STOP\"}]}\n\n")
		io.WriteString(w, "data: {\"usageMetadata\":{\"promptTokenCount\":80,\"candidatesTokenCount\":6}}\n\n")
	}
}
