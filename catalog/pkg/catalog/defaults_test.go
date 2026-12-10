package catalog

import (
	"testing"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
)

func TestDefaultCatalogResolvesUnlistedModelsPerKnownAPI(t *testing.T) {
	cat, err := NewDefaultModelCatalog(nil, nil)
	if err != nil {
		t.Fatalf("NewDefaultModelCatalog: %v", err)
	}

	gpt, ok := cat.Lookup("openai/gpt-5.2")
	if !ok {
		t.Fatal("openai/gpt-5.2 not found")
	}
	if gpt.API != agent.APIOpenAIResponses {
		t.Errorf("openai API = %s, want openai-responses as the default", gpt.API)
	}
	if gpt.ContextWindow != DefaultContextWindow {
		t.Errorf("openai/gpt-5.2 context window = %d, want the default %d", gpt.ContextWindow, DefaultContextWindow)
	}
	if !gpt.Capabilities.SupportsTools() || !gpt.Capabilities.SupportsMedia() || !gpt.Capabilities.SupportsReasoning() {
		t.Errorf("openai/gpt-5.2 capabilities = %+v, want the openai API defaults", gpt.Capabilities)
	}

	claude, ok := cat.Lookup("anthropic/claude-opus-4-5")
	if !ok {
		t.Fatal("anthropic/claude-opus-4-5 not found")
	}
	if claude.API != agent.APIAnthropic {
		t.Errorf("anthropic API = %s, want anthropic-messages", claude.API)
	}

	mistral, ok := cat.Lookup("mistral/ministral-14b")
	if !ok {
		t.Fatal("mistral/ministral-14b not found")
	}
	if mistral.API != agent.APIOpenAIChat {
		t.Errorf("mistral API = %s, want openai-chat (Mistral is OpenAI-compatible)", mistral.API)
	}

	gemini, ok := cat.Lookup("google/gemini-3-pro")
	if !ok {
		t.Fatal("google/gemini-3-pro not found")
	}
	if gemini.API != agent.APIGemini {
		t.Errorf("google API = %s, want gemini", gemini.API)
	}

	if _, ok := cat.Lookup("nosuchvendor/whatever"); ok {
		t.Error("a ref naming an unknown API resolved")
	}
}

func TestDefaultCatalogOverrides(t *testing.T) {
	cat, err := NewDefaultModelCatalog(map[string]APISpec{
		"openai": {
			BaseURL:      "https://openai.internal.example/v1",
			Capabilities: agent.Capabilities{Media: new(false)},
			Models: map[string]ModelSpec{
				"gpt-5.2": {ContextWindow: 272000},
			},
		},
		"local": {
			API:     agent.APIOpenAIChat,
			BaseURL: "http://localhost:8080/v1",
		},
	}, nil)
	if err != nil {
		t.Fatalf("NewDefaultModelCatalog: %v", err)
	}

	// A listed model keeps the API defaults, the model override and the
	// API-level capability override layered in.
	gpt, ok := cat.Lookup("openai/gpt-5.2")
	if !ok {
		t.Fatal("openai/gpt-5.2 not found")
	}
	if gpt.ContextWindow != 272000 {
		t.Errorf("gpt-5.2 context window = %d, want the override 272000", gpt.ContextWindow)
	}
	if gpt.Capabilities.SupportsMedia() {
		t.Error("gpt-5.2 media = true, want the API-level override false")
	}
	if !gpt.Capabilities.SupportsTools() {
		t.Error("gpt-5.2 tools = false, want the vendor default true")
	}

	// An unlisted model of an overridden API gets the overridden defaults.
	other, ok := cat.Lookup("openai/gpt-4o")
	if !ok {
		t.Fatal("openai/gpt-4o not found")
	}
	if other.ContextWindow != DefaultContextWindow {
		t.Errorf("openai/gpt-4o context window = %d, want the default", other.ContextWindow)
	}
	if other.Capabilities.SupportsMedia() {
		t.Error("openai/gpt-4o media = true, want the API-level override false")
	}

	// A user-defined API is added whole.
	local, ok := cat.Lookup("local/qwen3")
	if !ok {
		t.Fatal("local/qwen3 not found")
	}
	if local.API != agent.APIOpenAIChat {
		t.Errorf("local API = %s, want openai-chat", local.API)
	}

	// Vendors the user did not touch keep their defaults.
	if _, ok := cat.Lookup("anthropic/claude-sonnet-4-5"); !ok {
		t.Error("anthropic/claude-sonnet-4-5 not found after overriding only openai")
	}
}

func TestMergeAPIsKeepsBaseOnlyEntries(t *testing.T) {
	merged := MergeAPIs(DefaultAPIs(), map[string]APISpec{
		"openai": {BaseURL: "https://example.internal/v1"},
	})
	for _, vendor := range []string{"anthropic", "mistral", "google"} {
		if _, ok := merged[vendor]; !ok {
			t.Errorf("vendor %s lost in the merge", vendor)
		}
	}
	if merged["openai"].BaseURL != "https://example.internal/v1" {
		t.Errorf("openai base URL = %s, want the override", merged["openai"].BaseURL)
	}
	if merged["openai"].API != agent.APIOpenAIResponses {
		t.Errorf("openai API = %s, want the vendor default kept", merged["openai"].API)
	}
}

func TestDefaultContextWindowOverride(t *testing.T) {
	cat, err := ParseModelCatalog([]byte(`{
		"default_context_window": 128000,
		"apis": {"local": {"api": "openai-chat", "base_url": "http://localhost:8080/v1"}}
	}`))
	if err != nil {
		t.Fatalf("ParseModelCatalog: %v", err)
	}
	m, ok := cat.Lookup("local/qwen3")
	if !ok {
		t.Fatal("local/qwen3 not found")
	}
	if m.ContextWindow != 128000 {
		t.Errorf("context window = %d, want the catalog override 128000", m.ContextWindow)
	}

	// A model entry's own window still wins over the catalog default.
	cat2, err := NewDefaultModelCatalog(map[string]APISpec{
		"openai": {Models: map[string]ModelSpec{"gpt-5.2": {ContextWindow: 272000}}},
	}, nil)
	if err != nil {
		t.Fatalf("NewDefaultModelCatalog: %v", err)
	}
	cat2.DefaultContextWindow = 128000
	if m, _ := cat2.Lookup("openai/gpt-5.2"); m.ContextWindow != 272000 {
		t.Errorf("gpt-5.2 context window = %d, want the model entry 272000", m.ContextWindow)
	}
	if m, _ := cat2.Lookup("openai/other"); m.ContextWindow != 128000 {
		t.Errorf("openai/other context window = %d, want the catalog override 128000", m.ContextWindow)
	}
}
