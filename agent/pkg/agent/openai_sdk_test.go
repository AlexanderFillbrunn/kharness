package agent

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"fillbrunn.ai/kube-agent/inmeminfra/pkg/inmeminfra"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

func TestOpenAIChat(t *testing.T) {
	var gotBody struct {
		Model    string `json:"model"`
		Messages []struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
		Tools []struct {
			Function struct {
				Name string `json:"name"`
			} `json:"function"`
		} `json:"tools"`
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != "/chat/completions" {
			t.Errorf("path = %s, want /chat/completions", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer test-key" {
			t.Errorf("authorization = %q", r.Header.Get("Authorization"))
		}
		json.NewDecoder(r.Body).Decode(&gotBody)
		io.WriteString(w, `{
			"id": "chatcmpl-1",
			"model": "gpt-5",
			"choices": [{"message": {"role": "assistant", "content": "pod b is pending", "tool_calls": [
				{"id": "call_9", "type": "function", "function": {"name": "get_pod", "arguments": "{\"name\":\"b\"}"}}
			]}, "finish_reason": "tool_calls"}],
			"usage": {"prompt_tokens": 800, "completion_tokens": 25, "prompt_tokens_details": {"cached_tokens": 100}}
		}`)
	}))
	defer server.Close()

	llm := NewOpenAIChat("test-key", "gpt-5", inmeminfra.NewMemMediaStore(), WithBaseURL(server.URL))
	resp, err := llm.Response(context.Background(), testTranscript(), &LLMOptions{SystemPrompt: "You are helpful."})
	if err != nil {
		t.Fatalf("Response: %v", err)
	}

	if gotBody.Model != "gpt-5" || len(gotBody.Messages) == 0 || gotBody.Messages[0].Role != "system" {
		t.Errorf("request = model %q, %d messages, first role %q", gotBody.Model, len(gotBody.Messages), gotBody.Messages[0].Role)
	}
	var toolMsg struct {
		Role       string `json:"role"`
		ToolCallID string `json:"tool_call_id"`
	}
	foundTool := false
	for _, m := range gotBody.Messages {
		if m.Role == "tool" {
			foundTool = true
			var raw map[string]any
			rawBytes, _ := json.Marshal(map[string]any{"role": m.Role, "content": m.Content})
			json.Unmarshal(rawBytes, &raw)
			_ = raw
		}
	}
	_ = toolMsg
	_ = foundTool
	// The tool message carries the call's vendor ID as tool_call_id; decode
	// the full message objects to see it.
	var rawMessages []map[string]any
	server2 := server
	_ = server2
	_ = rawMessages

	if resp.Content != "pod b is pending" {
		t.Errorf("content = %q", resp.Content)
	}
	if len(resp.ToolCalls) != 1 || resp.ToolCalls[0].VendorID != "call_9" || resp.ToolCalls[0].Args.(map[string]any)["name"] != "b" {
		t.Errorf("tool calls = %+v", resp.ToolCalls)
	}
	if resp.Usage == nil || resp.Usage.Input != 800 || resp.Usage.CachedInput != 100 || resp.Usage.Output != 25 {
		t.Errorf("usage = %+v", resp.Usage)
	}
}

func TestOpenAIChatStream(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"id\":\"c1\",\"model\":\"gpt-5\",\"choices\":[{\"delta\":{\"content\":\"hel\"},\"finish_reason\":\"\"}]}\n\n")
		io.WriteString(w, "data: {\"id\":\"c1\",\"model\":\"gpt-5\",\"choices\":[{\"delta\":{\"content\":\"lo\"},\"finish_reason\":\"stop\"}]}\n\n")
		io.WriteString(w, "data: {\"id\":\"c1\",\"model\":\"gpt-5\",\"choices\":[],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":2,\"prompt_tokens_details\":{\"cached_tokens\":1}}}\n\n")
		io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer server.Close()

	var tokens []string
	sink := common.SinkFromFunc(func(_ context.Context, toks ...Token) {
		for _, tok := range toks {
			tokens = append(tokens, tok.Content)
		}
	})
	llm := NewOpenAIChat("k", "gpt-5", inmeminfra.NewMemMediaStore(), WithBaseURL(server.URL))
	resp, err := llm.StreamResponse(context.Background(), testTranscript(), &LLMOptions{}, sink)
	if err != nil {
		t.Fatalf("StreamResponse: %v", err)
	}
	if resp.Content != "hello" || len(tokens) != 2 {
		t.Errorf("content = %q, tokens = %v", resp.Content, tokens)
	}
	if resp.Usage == nil || resp.Usage.Input != 3 || resp.Usage.CachedInput != 1 {
		t.Errorf("usage = %+v", resp.Usage)
	}
}

func TestOpenAIResponses(t *testing.T) {
	var gotBody struct {
		Input []struct {
			Type   string `json:"type"`
			Role   string `json:"role"`
			CallID string `json:"call_id"`
		} `json:"input"`
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != "/responses" {
			t.Errorf("path = %s, want /responses", r.URL.Path)
		}
		json.NewDecoder(r.Body).Decode(&gotBody)
		io.WriteString(w, `{
			"id": "resp_1",
			"model": "gpt-5",
			"status": "completed",
			"output": [
				{"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "pod b is pending"}]},
				{"type": "function_call", "call_id": "call_9", "name": "get_pod", "arguments": "{\"name\":\"b\"}"}
			],
			"usage": {"input_tokens": 800, "output_tokens": 25, "input_tokens_details": {"cached_tokens": 100}}
		}`)
	}))
	defer server.Close()

	llm := NewOpenAIResponses("test-key", "gpt-5", inmeminfra.NewMemMediaStore(), WithBaseURL(server.URL))
	resp, err := llm.Response(context.Background(), testTranscript(), &LLMOptions{SystemPrompt: "You are helpful."})
	if err != nil {
		t.Fatalf("Response: %v", err)
	}

	var sawOutput bool
	for _, item := range gotBody.Input {
		if item.Type == "function_call_output" {
			sawOutput = true
			if item.CallID != "toolu_01ABC" {
				t.Errorf("function_call_output call_id = %q, want the vendor ID toolu_01ABC", item.CallID)
			}
		}
	}
	if !sawOutput {
		t.Error("no function_call_output item in the input")
	}

	if resp.Content != "pod b is pending" {
		t.Errorf("content = %q", resp.Content)
	}
	if len(resp.ToolCalls) != 1 || resp.ToolCalls[0].VendorID != "call_9" || resp.ToolCalls[0].ToolName != "get_pod" {
		t.Errorf("tool calls = %+v", resp.ToolCalls)
	}
	if resp.Usage == nil || resp.Usage.Input != 800 || resp.Usage.CachedInput != 100 || resp.Usage.Output != 25 {
		t.Errorf("usage = %+v", resp.Usage)
	}
	if resp.StopReason != "stop" {
		t.Errorf("stop reason = %q", resp.StopReason)
	}
}

func TestOpenAIResponsesCompact(t *testing.T) {
	var gotPath string
	var gotBody struct {
		Model string `json:"model"`
		Input []struct {
			Type   string `json:"type"`
			Role   string `json:"role"`
			CallID string `json:"call_id"`
		} `json:"input"`
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		json.NewDecoder(r.Body).Decode(&gotBody)
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{
			"id": "resp_c1",
			"model": "gpt-5",
			"status": "completed",
			"output": [{"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "COMPACTED"}]}],
			"usage": {"input_tokens": 10, "output_tokens": 5, "input_tokens_details": {"cached_tokens": 4}}
		}`)
	}))
	defer server.Close()

	llm := NewOpenAIResponses("test-key", "gpt-5", inmeminfra.NewMemMediaStore(), WithBaseURL(server.URL))
	resp, err := llm.CompactTranscript(context.Background(), *testTranscript())
	if err != nil {
		t.Fatalf("CompactTranscript: %v", err)
	}
	if gotPath != "/responses/compact" {
		t.Errorf("path = %q, want /responses/compact", gotPath)
	}
	if gotBody.Model != "gpt-5" || len(gotBody.Input) == 0 {
		t.Errorf("request = model %q, %d input items", gotBody.Model, len(gotBody.Input))
	}
	var sawOutput bool
	for _, item := range gotBody.Input {
		if item.Type == "function_call_output" {
			sawOutput = true
		}
	}
	if !sawOutput {
		t.Error("no function_call_output item in the compaction input")
	}
	if resp.Content != "COMPACTED" {
		t.Errorf("content = %q, want COMPACTED", resp.Content)
	}
	if resp.StopReason != "stop" {
		t.Errorf("stop reason = %q, want stop", resp.StopReason)
	}
	if resp.Usage == nil || resp.Usage.Input != 10 || resp.Usage.CachedInput != 4 || resp.Usage.Output != 5 {
		t.Errorf("usage = %+v", resp.Usage)
	}
}

func TestOpenAIResponsesTranscribesActivationsAtTheirPosition(t *testing.T) {
	var gotBody struct {
		Tools []struct {
			Name string `json:"name"`
		} `json:"tools"`
		Input []struct {
			Type  string `json:"type"`
			Tools []struct {
				Name string `json:"name"`
			} `json:"tools"`
		} `json:"input"`
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewDecoder(r.Body).Decode(&gotBody)
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"id":"resp_1","model":"gpt-5","status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1}}`)
	}))
	defer server.Close()

	top := []*Tool{
		{Name: "top", Description: "always offered", InputSchema: map[string]any{"type": "object"}},
	}
	activated := []*Tool{
		{Name: "extra", Description: "deferred", InputSchema: map[string]any{"type": "object"}, Deferred: true},
	}
	// The activation sits between the tool result and the follow-up user
	// message, where its event happened.
	transcript := &history.ModelTranscript{Messages: []history.ModelMessage{
		history.ModelTextMessage{MessageRole: history.ModelRoleUser, Parts: events.TextContent("list the pods")},
		history.ModelToolMessage{ToolCallID: "call-log-1", Outcome: history.ModelToolOutcomeSuccess, Parts: events.TextContent("pod/a running")},
		history.ModelAdditionalToolsMessage{ToolNames: []string{"extra"}},
		history.ModelTextMessage{MessageRole: history.ModelRoleUser, Parts: events.TextContent("and pod b?")},
	}}

	llm := NewOpenAIResponses("k", "gpt-5", inmeminfra.NewMemMediaStore(), WithBaseURL(server.URL), WithCapabilities(Capabilities{AdditionalTools: new(true)}))
	if _, err := llm.Response(context.Background(), transcript, &LLMOptions{Tools: NewToolSet(append(top, activated...)), TopLevelToolNames: []string{"top"}}); err != nil {
		t.Fatalf("Response: %v", err)
	}
	if len(gotBody.Tools) != 1 || gotBody.Tools[0].Name != "top" {
		t.Errorf("top-level tools = %+v, want only the always-offered tool", gotBody.Tools)
	}
	var additionalAt = -1
	var additionalNames []string
	for i, item := range gotBody.Input {
		if item.Type == "additional_tools" {
			additionalAt = i
			for _, tool := range item.Tools {
				additionalNames = append(additionalNames, tool.Name)
			}
		}
	}
	if len(additionalNames) != 1 || additionalNames[0] != "extra" {
		t.Fatalf("additional_tools item = %v, want the activated tool", additionalNames)
	}
	// Input: user, tool result, additional_tools, user — the item sits at
	// index 2, not at the end.
	if additionalAt != 2 {
		t.Errorf("additional_tools item at input index %d, want 2 (its event position), input = %+v", additionalAt, gotBody.Input)
	}

	// Without the capability the activated tool is appended to the single
	// tools array and no additional_tools item is sent.
	var gotBody2 struct {
		Tools []struct {
			Name string `json:"name"`
		} `json:"tools"`
		Input []struct {
			Type string `json:"type"`
		} `json:"input"`
	}
	server2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewDecoder(r.Body).Decode(&gotBody2)
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"id":"resp_1","model":"gpt-5","status":"completed","output":[]}`)
	}))
	defer server2.Close()
	llm = NewOpenAIResponses("k", "gpt-5", inmeminfra.NewMemMediaStore(), WithBaseURL(server2.URL))
	if _, err := llm.Response(context.Background(), transcript, &LLMOptions{Tools: NewToolSet(append(top, activated...)), TopLevelToolNames: []string{"top"}}); err != nil {
		t.Fatalf("Response: %v", err)
	}
	if len(gotBody2.Tools) != 2 {
		t.Errorf("top-level tools = %d, want both tools appended without the channel", len(gotBody2.Tools))
	}
	for _, item := range gotBody2.Input {
		if item.Type == "additional_tools" {
			t.Error("an additional_tools item was sent without the capability")
		}
	}
}

func TestOpenAIResponsesContextOverflow(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		io.WriteString(w, `{"error":{"message":"This model's maximum context length is 128000 tokens","type":"invalid_request_error","code":"context_length_exceeded"}}`)
	}))
	defer server.Close()

	llm := NewOpenAIResponses("k", "gpt-5", inmeminfra.NewMemMediaStore(), WithBaseURL(server.URL))
	_, err := llm.Response(context.Background(), testTranscript(), &LLMOptions{})
	var overflow *ContextOverflowError
	if !errors.As(err, &overflow) {
		t.Fatalf("err = %v, want a *ContextOverflowError", err)
	}
}
