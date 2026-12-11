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
		{"openai/gpt-5", &agent.OpenAIResponses{}},
		{"anthropic/claude-opus-4-5", &agent.AnthropicSDK{}},
		{"google/gemini-3-pro", &agent.GeminiSDK{}},
		{"mistral/ministral-14b", &agent.OpenAIChat{}},
		{"local/qwen3", &agent.OpenAIChat{}},
	}
	for _, tc := range cases {
		llm, err := resolver.ResolveModel(context.Background(), tc.ref, "cred", media, agent.Capabilities{})
		if err != nil {
			t.Errorf("ResolveModel(%s): %v", tc.ref, err)
			continue
		}
		switch tc.want.(type) {
		case *agent.OpenAIChat:
			if _, ok := llm.(*agent.OpenAIChat); !ok {
				t.Errorf("%s resolved to %T, want *agent.OpenAIChat", tc.ref, llm)
			}
		case *agent.OpenAIResponses:
			if _, ok := llm.(*agent.OpenAIResponses); !ok {
				t.Errorf("%s resolved to %T, want *agent.OpenAIResponses", tc.ref, llm)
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

	if _, err := resolver.ResolveModel(context.Background(), "nosuchapi/x", "cred", media, agent.Capabilities{}); err == nil {
		t.Error("an unknown API resolved, want an error")
	}
}

func TestCatalogModelResolverLayersModelCapabilitiesAtConstruction(t *testing.T) {
	cat, err := NewDefaultModelCatalog(nil, nil)
	if err != nil {
		t.Fatalf("NewDefaultModelCatalog: %v", err)
	}
	resolver := NewCatalogModelResolver(cat)
	media := inmeminfra.NewMemMediaStore()

	// The "openai" API declares tools, media, reasoning and provider
	// compaction; the model's declaration turns reasoning off and leaves
	// the rest to the API.
	modelCaps := agent.Capabilities{Reasoning: new(false)}
	llm, err := resolver.ResolveModel(context.Background(), "openai/gpt-5", "cred", media, modelCaps)
	if err != nil {
		t.Fatalf("ResolveModel: %v", err)
	}
	caps := llm.DefaultCapabilities()
	if !caps.SupportsTools() || !caps.SupportsMedia() || !caps.SupportsProviderCompaction() {
		t.Errorf("caps = %+v, want the API's tools/media/compaction carried through", caps)
	}
	if caps.SupportsReasoning() {
		t.Errorf("caps = %+v, want the model's reasoning=false to win over the API's", caps)
	}
}

func TestCatalogModelResolverAppliesBaseURL(t *testing.T) {
	cat, err := NewDefaultModelCatalog(map[string]APISpec{
		"local": {API: agent.APIOpenAIChat, BaseURL: "http://localhost:8080/v1/"},
	}, nil)
	if err != nil {
		t.Fatalf("NewDefaultModelCatalog: %v", err)
	}
	llm, err := NewCatalogModelResolver(cat).ResolveModel(context.Background(), "local/qwen3", "cred", inmeminfra.NewMemMediaStore(), agent.Capabilities{})
	if err != nil {
		t.Fatalf("ResolveModel: %v", err)
	}
	o, ok := llm.(*agent.OpenAIChat)
	if !ok {
		t.Fatalf("local/qwen3 resolved to %T, want *agent.OpenAIChat", llm)
	}
	if o.BaseURL() != "http://localhost:8080/v1" {
		t.Errorf("base URL = %q, want the trimmed override", o.BaseURL())
	}
}
