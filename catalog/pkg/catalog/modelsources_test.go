package catalog

import (
	"context"
	"testing"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
	"fillbrunn.ai/kube-agent/inmeminfra/pkg/inmeminfra"
)

func TestCatalogModelResolverPicksImplementationByAPI(t *testing.T) {
	cat, err := NewDefaultModelCatalog(map[string]APISpec{
		"local": {API: agent.APIOpenAIChat, BaseURL: "http://localhost:8080/v1"},
	}, nil)
	if err != nil {
		t.Fatalf("NewDefaultModelCatalog: %v", err)
	}
	resolver := NewCatalogModelResolver(cat)
	media := inmeminfra.NewMemMediaStore()

	cases := []struct {
		ref  string
		want any
	}{
		{"openai/gpt-5", &agent.OpenAISDK{}},
		{"anthropic/claude-opus-4-5", &agent.AnthropicSDK{}},
		{"google/gemini-3-pro", &agent.GeminiSDK{}},
		{"mistral/ministral-14b", &agent.OpenAISDK{}},
		{"local/qwen3", &agent.OpenAISDK{}},
	}
	for _, tc := range cases {
		llm, err := resolver.ResolveModel(context.Background(), tc.ref, "cred", media)
		if err != nil {
			t.Errorf("ResolveModel(%s): %v", tc.ref, err)
			continue
		}
		switch tc.want.(type) {
		case *agent.OpenAISDK:
			if _, ok := llm.(*agent.OpenAISDK); !ok {
				t.Errorf("%s resolved to %T, want *agent.OpenAISDK", tc.ref, llm)
			}
		case *agent.AnthropicSDK:
			if _, ok := llm.(*agent.AnthropicSDK); !ok {
				t.Errorf("%s resolved to %T, want *agent.AnthropicSDK", tc.ref, llm)
			}
		case *agent.GeminiSDK:
			if _, ok := llm.(*agent.GeminiSDK); !ok {
				t.Errorf("%s resolved to %T, want *agent.GeminiSDK", tc.ref, llm)
			}
		}
	}

	if _, err := resolver.ResolveModel(context.Background(), "nosuchapi/x", "cred", media); err == nil {
		t.Error("an unknown API resolved, want an error")
	}
}

func TestCatalogModelResolverAppliesBaseURL(t *testing.T) {
	cat, err := NewDefaultModelCatalog(map[string]APISpec{
		"local": {API: agent.APIOpenAIChat, BaseURL: "http://localhost:8080/v1/"},
	}, nil)
	if err != nil {
		t.Fatalf("NewDefaultModelCatalog: %v", err)
	}
	llm, err := NewCatalogModelResolver(cat).ResolveModel(context.Background(), "local/qwen3", "cred", inmeminfra.NewMemMediaStore())
	if err != nil {
		t.Fatalf("ResolveModel: %v", err)
	}
	o, ok := llm.(*agent.OpenAISDK)
	if !ok {
		t.Fatalf("local/qwen3 resolved to %T, want *agent.OpenAISDK", llm)
	}
	if o.BaseURL() != "http://localhost:8080/v1" {
		t.Errorf("base URL = %q, want the trimmed override", o.BaseURL())
	}
}
