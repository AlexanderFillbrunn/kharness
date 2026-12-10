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
)

func TestOpenAIResponses(t *testing.T) {
	var gotBody openAIResponsesRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/responses" {
			t.Errorf("path = %s, want /responses", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer test-key" {
			t.Errorf("authorization = %q", r.Header.Get("Authorization"))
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

	llm := NewOpenAILegacy("test-key", "gpt-5", inmeminfra.NewMemMediaStore(), WithBaseURL(server.URL), WithAPI(APIOpenAIResponses))
	resp, err := llm.Response(context.Background(), testTranscript(), &LLMOptions{SystemPrompt: "You are helpful."})
	if err != nil {
		t.Fatalf("Response: %v", err)
	}

	// The transcript arrives as a flat input list: the tool result is a
	// function_call_output addressed by the call's vendor ID.
	var sawOutput bool
	for _, item := range gotBody.Input {
		if item.Type == "function_call_output" {
			sawOutput = true
			if item.CallID != "toolu_01ABC" {
				t.Errorf("function_call_output call_id = %q, want the vendor ID toolu_01ABC", item.CallID)
			}
		}
		if item.Type == "function_call" && item.Name != "list_pods" {
			t.Errorf("function_call name = %q", item.Name)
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
	if resp.ToolCalls[0].Args.(map[string]any)["name"] != "b" {
		t.Errorf("args = %+v", resp.ToolCalls[0].Args)
	}
	if resp.Usage == nil || resp.Usage.Input != 800 || resp.Usage.CachedInput != 100 || resp.Usage.Output != 25 {
		t.Errorf("usage = %+v", resp.Usage)
	}
	if resp.StopReason != "stop" {
		t.Errorf("stop reason = %q", resp.StopReason)
	}
}

func TestOpenAIResponsesStream(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"hel\"}\n\n")
		io.WriteString(w, "data: {\"type\":\"response.output_text.delta\",\"delta\":\"lo\"}\n\n")
		io.WriteString(w, "data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\",\"call_id\":\"call_7\",\"name\":\"f\",\"arguments\":\"{}\"}}\n\n")
		io.WriteString(w, "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_2\",\"model\":\"gpt-5\",\"status\":\"completed\",\"output\":[],\"usage\":{\"input_tokens\":3,\"output_tokens\":2}}}\n\n")
		io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer server.Close()

	var tokens []string
	sink := common.SinkFromFunc(func(_ context.Context, toks ...Token) {
		for _, tok := range toks {
			tokens = append(tokens, tok.Content)
		}
	})
	llm := NewOpenAILegacy("k", "gpt-5", inmeminfra.NewMemMediaStore(), WithBaseURL(server.URL), WithAPI(APIOpenAIResponses))
	resp, err := llm.StreamResponse(context.Background(), testTranscript(), &LLMOptions{}, sink)
	if err != nil {
		t.Fatalf("StreamResponse: %v", err)
	}
	if resp.Content != "hello" || len(tokens) != 2 {
		t.Errorf("content = %q, tokens = %v", resp.Content, tokens)
	}
	if len(resp.ToolCalls) != 1 || resp.ToolCalls[0].VendorID != "call_7" {
		t.Errorf("tool calls = %+v", resp.ToolCalls)
	}
	if resp.Usage == nil || resp.Usage.Input != 3 {
		t.Errorf("usage = %+v", resp.Usage)
	}
}

func TestOpenAIResponsesContextOverflow(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		io.WriteString(w, `{"error":{"message":"This model's maximum context length is 128000 tokens","type":"invalid_request_error","code":"context_length_exceeded"}}`)
	}))
	defer server.Close()

	llm := NewOpenAILegacy("k", "gpt-5", inmeminfra.NewMemMediaStore(), WithBaseURL(server.URL), WithAPI(APIOpenAIResponses))
	_, err := llm.Response(context.Background(), testTranscript(), &LLMOptions{})
	var overflow *ContextOverflowError
	if !errors.As(err, &overflow) {
		t.Fatalf("err = %v, want a *ContextOverflowError", err)
	}
}
