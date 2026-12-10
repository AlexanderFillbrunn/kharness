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
		{"openai/gpt-5", &agent.OpenAI{}},
		{"anthropic/claude-opus-4-5", &agent.Anthropic{}},
		{"google/gemini-3-pro", &agent.Gemini{}},
		{"mistral/ministral-14b", &agent.OpenAI{}},
		{"local/qwen3", &agent.OpenAI{}},
	}
	for _, tc := range cases {
		llm, err := resolver.ResolveModel(context.Background(), tc.ref, "cred", media)
		if err != nil {
			t.Errorf("ResolveModel(%s): %v", tc.ref, err)
			continue
		}
		switch tc.want.(type) {
		case *agent.OpenAI:
			if _, ok := llm.(*agent.OpenAI); !ok {
				t.Errorf("%s resolved to %T, want *agent.OpenAI", tc.ref, llm)
			}
		case *agent.Anthropic:
			if _, ok := llm.(*agent.Anthropic); !ok {
				t.Errorf("%s resolved to %T, want *agent.Anthropic", tc.ref, llm)
			}
		case *agent.Gemini:
			if _, ok := llm.(*agent.Gemini); !ok {
				t.Errorf("%s resolved to %T, want *agent.Gemini", tc.ref, llm)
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
	o, ok := llm.(*agent.OpenAI)
	if !ok {
		t.Fatalf("local/qwen3 resolved to %T, want *agent.OpenAI", llm)
	}
	if o.BaseURL != "http://localhost:8080/v1" {
		t.Errorf("base URL = %q, want the trimmed override", o.BaseURL)
	}
}
