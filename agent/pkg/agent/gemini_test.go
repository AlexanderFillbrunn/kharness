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

type geminiWireRequest struct {
	Contents []struct {
		Role  string `json:"role"`
		Parts []struct {
			Text             string `json:"text"`
			FunctionResponse *struct {
				Name     string         `json:"name"`
				Response map[string]any `json:"response"`
			} `json:"functionResponse"`
		} `json:"parts"`
	} `json:"contents"`
	SystemInstruction *struct {
		Parts []struct {
			Text string `json:"text"`
		} `json:"parts"`
	} `json:"systemInstruction"`
}

func TestGeminiResponse(t *testing.T) {
	var gotBody geminiWireRequest
	var gotKey, gotPath string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		gotKey = r.Header.Get("x-goog-api-key")
		gotPath = r.URL.Path
		json.NewDecoder(r.Body).Decode(&gotBody)
		io.WriteString(w, `{
			"candidates": [{
				"content": {"role": "model", "parts": [
					{"text": "pod b is pending"},
					{"functionCall": {"name": "get_pod", "args": {"name": "b"}}}
				]},
				"finishReason": "STOP"
			}],
			"usageMetadata": {"promptTokenCount": 900, "candidatesTokenCount": 30, "cachedContentTokenCount": 100},
			"modelVersion": "gemini-3-pro-002"
		}`)
	}))
	defer server.Close()

	llm := NewGemini("test-key", "gemini-3-pro", inmeminfra.NewMemMediaStore(), WithGeminiBaseURL(server.URL))
	resp, err := llm.Response(context.Background(), testTranscript(), &LLMOptions{SystemPrompt: "You are helpful."})
	if err != nil {
		t.Fatalf("Response: %v", err)
	}

	if gotPath != "/v1beta/models/gemini-3-pro:generateContent" {
		t.Errorf("path = %s, want the generateContent method", gotPath)
	}
	if gotKey != "test-key" {
		t.Errorf("api key header = %q", gotKey)
	}
	if gotBody.SystemInstruction == nil || len(gotBody.SystemInstruction.Parts) != 1 || gotBody.SystemInstruction.Parts[0].Text != "You are helpful." {
		t.Errorf("systemInstruction = %+v", gotBody.SystemInstruction)
	}
	// The tool result answers the call by its name, as Gemini addresses calls.
	found := false
	for _, c := range gotBody.Contents {
		for _, p := range c.Parts {
			if p.FunctionResponse != nil {
				found = true
				if p.FunctionResponse.Name != "list_pods" {
					t.Errorf("functionResponse name = %q, want list_pods", p.FunctionResponse.Name)
				}
			}
		}
	}
	if !found {
		t.Error("no functionResponse part in the request contents")
	}

	if resp.Content != "pod b is pending" {
		t.Errorf("content = %q", resp.Content)
	}
	if len(resp.ToolCalls) != 1 || resp.ToolCalls[0].ToolName != "get_pod" {
		t.Errorf("tool calls = %+v", resp.ToolCalls)
	}
	if resp.Usage == nil || resp.Usage.Input != 900 || resp.Usage.CachedInput != 100 || resp.Usage.Output != 30 {
		t.Errorf("usage = %+v", resp.Usage)
	}
	if resp.ModelID != "gemini-3-pro-002" || resp.StopReason != "STOP" {
		t.Errorf("model/stop = %q %q", resp.ModelID, resp.StopReason)
	}
}

func TestGeminiStream(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != "/v1beta/models/gemini-3-pro:streamGenerateContent" || r.URL.RawQuery != "alt=sse" {
			t.Errorf("path/query = %s?%s", r.URL.Path, r.URL.RawQuery)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"hel\"}]}}]}\n\n")
		io.WriteString(w, "data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"lo\"}]},\"finishReason\":\"STOP\"}]}\n\n")
		io.WriteString(w, "data: {\"usageMetadata\":{\"promptTokenCount\":5,\"candidatesTokenCount\":2}}\n\n")
	}))
	defer server.Close()

	var tokens []string
	sink := common.SinkFromFunc(func(_ context.Context, toks ...Token) {
		for _, tok := range toks {
			tokens = append(tokens, tok.Content)
		}
	})
	llm := NewGemini("k", "gemini-3-pro", inmeminfra.NewMemMediaStore(), WithGeminiBaseURL(server.URL))
	resp, err := llm.StreamResponse(context.Background(), testTranscript(), &LLMOptions{}, sink)
	if err != nil {
		t.Fatalf("StreamResponse: %v", err)
	}
	if resp.Content != "hello" {
		t.Errorf("content = %q, want %q", resp.Content, "hello")
	}
	if len(tokens) != 2 || tokens[0] != "hel" || tokens[1] != "lo" {
		t.Errorf("tokens = %v", tokens)
	}
	if resp.Usage == nil || resp.Usage.Input != 5 {
		t.Errorf("usage = %+v", resp.Usage)
	}
}

func TestGeminiContextOverflow(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		io.WriteString(w, `{"error":{"code":400,"status":"INVALID_ARGUMENT","message":"GenerateContent request is too large: exceeds the model's maximum context length of 1M tokens"}}`)
	}))
	defer server.Close()

	llm := NewGemini("k", "gemini-3-pro", inmeminfra.NewMemMediaStore(), WithGeminiBaseURL(server.URL))
	_, err := llm.Response(context.Background(), testTranscript(), &LLMOptions{})
	var overflow *ContextOverflowError
	if !errors.As(err, &overflow) {
		t.Fatalf("err = %v, want a *ContextOverflowError", err)
	}
}
