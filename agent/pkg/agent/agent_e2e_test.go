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
// of the OpenAI Chat Completions API: the SDK client is pointed at the mock
// by base URL, the session log is a real FileStore JSONL, and the mock answers
// the first turn with a streamed tool call and the second with the final text.
// The assertions read the session log back from disk, so the whole path —
// request encoding, SDK transport, tool execution, event recording — is
// exercised.
func TestEndToEndAgainstMockVendor(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/chat/completions" {
			t.Errorf("path = %s, want /chat/completions", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer e2e-key" {
			t.Errorf("authorization = %q", r.Header.Get("Authorization"))
		}
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")

		var req struct {
			Stream   bool `json:"stream"`
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		if err := json.Unmarshal(body, &req); err != nil {
			t.Errorf("decode request: %v", err)
		}
		hasToolResult := false
		for _, m := range req.Messages {
			if m.Role == "tool" {
				hasToolResult = true
			}
		}

		// The loop streams every turn, so both answers are SSE.
		if !req.Stream {
			t.Error("turn should be streamed")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		if !hasToolResult {
			// First turn: stream a tool call.
			io.WriteString(w, "data: {\"id\":\"c1\",\"model\":\"gpt-5\",\"choices\":[{\"delta\":{\"content\":\"checking\"},\"finish_reason\":\"\"}]}\n\n")
			io.WriteString(w, "data: {\"id\":\"c1\",\"model\":\"gpt-5\",\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_abc\",\"type\":\"function\",\"function\":{\"name\":\"list_pods\",\"arguments\":\"{\\\"namespace\\\":\\\"kube-system\\\"}\"}}]},\"finish_reason\":\"\"}]}\n\n")
			io.WriteString(w, "data: {\"id\":\"c1\",\"model\":\"gpt-5\",\"choices\":[{\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n")
			io.WriteString(w, "data: {\"id\":\"c1\",\"model\":\"gpt-5\",\"choices\":[],\"usage\":{\"prompt_tokens\":50,\"completion_tokens\":10}}\n\n")
			io.WriteString(w, "data: [DONE]\n\n")
			return
		}
		// Second turn: the tool result is in, stream the final text.
		io.WriteString(w, "data: {\"id\":\"c2\",\"model\":\"gpt-5\",\"choices\":[{\"delta\":{\"content\":\"two pods are pending\"},\"finish_reason\":\"\"}]}\n\n")
		io.WriteString(w, "data: {\"id\":\"c2\",\"model\":\"gpt-5\",\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n")
		io.WriteString(w, "data: {\"id\":\"c2\",\"model\":\"gpt-5\",\"choices\":[],\"usage\":{\"prompt_tokens\":80,\"completion_tokens\":6}}\n\n")
		io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer server.Close()

	registry := registryWith(t, "list_pods", func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "2 pending"}}}, nil
	})

	llm := NewOpenAI("e2e-key", "gpt-5", inmeminfra.NewMemMediaStore(), WithSDKBaseURL(server.URL))

	store, err := common.OpenFile(filepath.Join(t.TempDir(), "session.jsonl"))
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	persistor := &stampingPersistor{EventPersistor: store}

	// Seed the opening user message through the store, so its sequence number
	// comes from the log, then fold the log into the history the run works.
	arcID := testArcID
	seed := &events.Event{
		SessionID: testSessionID, ID: testArcID, Typ: events.UserMessageEventType, CorrelationID: &arcID,
		Actor:   users.Actor{UserID: "alice", TenantID: "acme"},
		Payload: events.UserMessagePayload{Content: events.TextContent("how many pods are pending?"), Actor: users.Actor{UserID: "alice", TenantID: "acme"}},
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

	// Read the session log back from disk and replay it.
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

