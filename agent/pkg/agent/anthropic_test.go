package agent

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"fillbrunn.ai/kube-agent/inmeminfra/pkg/inmeminfra"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

func testTranscript() *history.ModelTranscript {
	return &history.ModelTranscript{Messages: []history.ModelMessage{
		history.ModelTextMessage{MessageRole: history.ModelRoleUser, Parts: []events.ContentPart{{Text: "list the pods"}}},
		history.ModelAssistantMessage{
			Content: "let me check",
			ToolCalls: []history.ModelToolCall{{
				ID:       "call-log-1",
				VendorID: "toolu_01ABC",
				Name:     "list_pods",
				Args:     map[string]any{"namespace": "default"},
			}},
		},
		history.ModelToolMessage{
			ToolCallID: "call-log-1",
			Outcome:    history.ModelToolOutcomeSuccess,
			Parts:      []events.ContentPart{{Text: "pod/a running"}},
		},
		history.ModelTextMessage{MessageRole: history.ModelRoleUser, Parts: []events.ContentPart{{Text: "and pod b?"}}},
	}}
}

type anthropicWireRequest struct {
	Model     string `json:"model"`
	MaxTokens int64  `json:"max_tokens"`
	System    []struct {
		Text string `json:"text"`
	} `json:"system"`
	Messages []struct {
		Role    string          `json:"role"`
		Content json.RawMessage `json:"content"`
	} `json:"messages"`
	Tools []struct {
		Name        string `json:"name"`
		Description string `json:"description"`
	} `json:"tools"`
}

func TestAnthropicResponse(t *testing.T) {
	var gotBody anthropicWireRequest
	var gotKey, gotVersion string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != "/v1/messages" && r.URL.Path != "/messages" {
			t.Errorf("path = %s", r.URL.Path)
		}
		gotKey = r.Header.Get("x-api-key")
		if gotKey == "" {
			gotKey = strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		}
		gotVersion = r.Header.Get("anthropic-version")
		json.NewDecoder(r.Body).Decode(&gotBody)
		io.WriteString(w, `{
			"id": "msg_01XYZ",
			"model": "claude-opus-4-5",
			"content": [
				{"type": "text", "text": "pod b is pending"},
				{"type": "tool_use", "id": "toolu_02DEF", "name": "get_pod", "input": {"name": "b"}}
			],
			"stop_reason": "tool_use",
			"usage": {"input_tokens": 1200, "output_tokens": 40, "cache_read_input_tokens": 300}
		}`)
	}))
	defer server.Close()

	llm := NewAnthropic("test-key", "claude-opus-4-5", inmeminfra.NewMemMediaStore(), WithAnthropicBaseURL(server.URL))
	resp, err := llm.Response(context.Background(), testTranscript(), &LLMOptions{SystemPrompt: "You are helpful."})
	if err != nil {
		t.Fatalf("Response: %v", err)
	}

	if gotKey != "test-key" || gotVersion == "" {
		t.Errorf("headers = %q %q, want the api key and a version", gotKey, gotVersion)
	}
	if len(gotBody.System) != 1 || gotBody.System[0].Text != "You are helpful." {
		t.Errorf("system = %+v, want the system prompt", gotBody.System)
	}
	if gotBody.MaxTokens != anthropicDefaultMaxTokens {
		t.Errorf("max_tokens = %d, want the default %d", gotBody.MaxTokens, anthropicDefaultMaxTokens)
	}
	// The user messages merge around the exchange as the Messages API
	// requires: user, assistant, then one user message carrying the tool
	// result block (answered by its vendor ID) and the follow-up text.
	if len(gotBody.Messages) != 3 {
		t.Fatalf("messages = %d, want 3 (user, assistant, user): %+v", len(gotBody.Messages), gotBody.Messages)
	}
	var blocks []map[string]any
	if err := json.Unmarshal(gotBody.Messages[2].Content, &blocks); err != nil {
		t.Fatalf("last message content is not a block list: %v", err)
	}
	found := false
	for _, b := range blocks {
		if b["type"] == "tool_result" {
			found = true
			if b["tool_use_id"] != "toolu_01ABC" {
				t.Errorf("tool_result tool_use_id = %q, want toolu_01ABC", b["tool_use_id"])
			}
		}
	}
	if !found {
		t.Errorf("no tool_result block in %s", gotBody.Messages[2].Content)
	}

	if resp.Content != "pod b is pending" {
		t.Errorf("content = %q", resp.Content)
	}
	if len(resp.ToolCalls) != 1 || resp.ToolCalls[0].VendorID != "toolu_02DEF" || resp.ToolCalls[0].ToolName != "get_pod" {
		t.Errorf("tool calls = %+v", resp.ToolCalls)
	}
	if resp.Usage == nil || resp.Usage.Input != 1200 || resp.Usage.CachedInput != 300 || resp.Usage.Output != 40 {
		t.Errorf("usage = %+v", resp.Usage)
	}
	if resp.StopReason != "tool_use" || resp.ModelID != "claude-opus-4-5" {
		t.Errorf("stop/model = %q %q", resp.StopReason, resp.ModelID)
	}
}

func TestAnthropicStream(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"model\":\"claude\",\"usage\":{\"input_tokens\":10}}}\n\n")
		io.WriteString(w, "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n")
		io.WriteString(w, "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hello \"}}\n\n")
		io.WriteString(w, "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"world\"}}\n\n")
		io.WriteString(w, "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_9\",\"name\":\"f\",\"input\":{}}}\n\n")
		io.WriteString(w, "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"a\\\":1}\"}}\n\n")
		io.WriteString(w, "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":5}}\n\n")
		io.WriteString(w, "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
	}))
	defer server.Close()

	var tokens []string
	sink := common.SinkFromFunc(func(_ context.Context, toks ...Token) {
		for _, tok := range toks {
			tokens = append(tokens, tok.Content)
		}
	})
	llm := NewAnthropic("k", "claude", inmeminfra.NewMemMediaStore(), WithAnthropicBaseURL(server.URL))
	resp, err := llm.StreamResponse(context.Background(), testTranscript(), &LLMOptions{}, sink)
	if err != nil {
		t.Fatalf("StreamResponse: %v", err)
	}
	if resp.Content != "hello world" {
		t.Errorf("content = %q, want %q", resp.Content, "hello world")
	}
	if strings.Join(tokens, "") != "hello world" {
		t.Errorf("streamed tokens = %v", tokens)
	}
	if len(resp.ToolCalls) != 1 || resp.ToolCalls[0].VendorID != "toolu_9" || resp.ToolCalls[0].Args.(map[string]any)["a"] != float64(1) {
		t.Errorf("tool calls = %+v", resp.ToolCalls)
	}
	if resp.Usage == nil || resp.Usage.Output != 5 || resp.Usage.Input != 10 {
		t.Errorf("usage = %+v", resp.Usage)
	}
}

func TestAnthropicContextOverflow(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		io.WriteString(w, `{"type":"error","error":{"type":"invalid_request_error","message":"This request is too large: prompt is too long for the context window."}}`)
	}))
	defer server.Close()

	llm := NewAnthropic("k", "claude", inmeminfra.NewMemMediaStore(), WithAnthropicBaseURL(server.URL))
	_, err := llm.Response(context.Background(), testTranscript(), &LLMOptions{})
	var overflow *ContextOverflowError
	if !errors.As(err, &overflow) {
		t.Fatalf("err = %v, want a *ContextOverflowError", err)
	}
}
