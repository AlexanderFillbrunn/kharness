package catalog

import (
	"testing"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
)

func testCatalogJSON() []byte {
	return []byte(`{
		"apis": {
			"openai": {
				"api": "openai-chat",
				"base_url": "https://api.openai.com/v1",
				"capabilities": {"tools": true, "media": true, "reasoning": true},
				"models": {
					"gpt-5": {
						"context_window": 400000,
						"capabilities": {"additional_tools": false}
					}
				}
			},
			"anthropic": {
				"api": "anthropic-messages",
				"base_url": "https://api.anthropic.com/v1",
				"capabilities": {"tools": true, "additional_tools": true, "provider_compaction": true},
				"models": {
					"claude-opus-5-5": {"context_window": 200000}
				}
			}
		}
	}`)
}

func TestCatalogLookupLayersCapabilities(t *testing.T) {
	cat, err := ParseModelCatalog(testCatalogJSON())
	if err != nil {
		t.Fatalf("ParseModelCatalog: %v", err)
	}

	// The model override wins where set; the API defaults carry the rest.
	gpt5, ok := cat.Lookup("openai/gpt-5")
	if !ok {
		t.Fatal("openai/gpt-5 not found")
	}
	if gpt5.API != agent.APIOpenAIChat || gpt5.ContextWindow != 400000 {
		t.Errorf("gpt-5 = %+v, want openai-chat with a 400000 window", gpt5)
	}
	if gpt5.Capabilities.SupportsAdditionalTools() {
		t.Error("gpt-5 additional_tools = true, want the model override false")
	}
	if !gpt5.Capabilities.SupportsTools() || !gpt5.Capabilities.SupportsMedia() || !gpt5.Capabilities.SupportsReasoning() {
		t.Errorf("gpt-5 capabilities = %+v, want tools/media/reasoning inherited from the API", gpt5.Capabilities)
	}

	// A model with no overrides gets the API defaults whole.
	opus, ok := cat.Lookup("anthropic/claude-opus-5-5")
	if !ok {
		t.Fatal("anthropic/claude-opus-5-5 not found")
	}
	if opus.API != agent.APIAnthropic {
		t.Errorf("opus API = %s, want anthropic-messages", opus.API)
	}
	if !opus.Capabilities.SupportsAdditionalTools() || !opus.Capabilities.SupportsProviderCompaction() {
		t.Errorf("opus capabilities = %+v, want additional_tools and provider_compaction from the API defaults", opus.Capabilities)
	}
	if opus.Capabilities.SupportsMedia() {
		t.Error("opus media = true, want unset (the anthropic API default does not set it)")
	}

	// The bare model name resolves too, full ref wins on collision.
	if _, ok := cat.Lookup("gpt-5"); !ok {
		t.Error("bare name gpt-5 not found")
	}
	// A model the API does not list resolves with the API's defaults; a ref
	// naming an unknown API does not.
	if m, ok := cat.Lookup("openai/no-such-model"); !ok {
		t.Error("an unlisted model of a known API not found")
	} else if m.API != agent.APIOpenAIChat || m.ContextWindow != DefaultContextWindow {
		t.Errorf("openai/no-such-model = %+v, want the openai API defaults", m)
	}
	if _, ok := cat.Lookup("nosuchapi/whatever"); ok {
		t.Error("a ref naming an unknown API resolved")
	}
}

// A model with no context window gets the catalog default.
func TestCatalogDefaultsContextWindow(t *testing.T) {
	cat, err := ParseModelCatalog([]byte(`{"apis":{"local":{"api":"openai-chat","base_url":"http://localhost:8080","models":{"tiny":{}}}}}`))
	if err != nil {
		t.Fatalf("ParseModelCatalog: %v", err)
	}
	m, ok := cat.Lookup("local/tiny")
	if !ok {
		t.Fatal("local/tiny not found")
	}
	if m.ContextWindow != DefaultContextWindow {
		t.Errorf("context window = %d, want the default %d", m.ContextWindow, DefaultContextWindow)
	}
	if m.Capabilities.SupportsTools() {
		t.Error("tiny supports tools, want the conservative unset default")
	}
}

// A model key containing a slash would make the flattened ref ambiguous.
func TestNewModelCatalogRefusesAmbiguousModelKeys(t *testing.T) {
	_, err := NewModelCatalog(map[string]APISpec{
		"openai": {API: agent.APIOpenAIChat, Models: map[string]ModelSpec{"a/b": {}}},
	}, nil)
	if err == nil {
		t.Fatal("a model key with a slash was accepted")
	}
}

// Flat model entries are taken verbatim and win over nested ones, keyed by
// full ref or bare name — the old MapModelCatalog behavior.
func TestCatalogFlatEntriesAreVerbatim(t *testing.T) {
	cat, err := NewModelCatalog(nil, map[string]agent.Model{
		"test/gpt-4o": {Ref: "test/gpt-4o", API: agent.APIOpenAIChat, ContextWindow: 90000},
	})
	if err != nil {
		t.Fatalf("NewModelCatalog: %v", err)
	}
	m, ok := cat.Lookup("test/gpt-4o")
	if !ok || m.ContextWindow != 90000 {
		t.Errorf("flat full ref = %+v, %v, want the verbatim entry", m, ok)
	}
	if _, ok := cat.Lookup("gpt-4o"); !ok {
		t.Error("flat bare name not found")
	}

	// A flat entry wins over a nested one with the same ref.
	both, err := NewModelCatalog(
		map[string]APISpec{"test": {API: agent.APIOpenAIChat, Models: map[string]ModelSpec{"gpt-4o": {ContextWindow: 1}}}},
		map[string]agent.Model{"test/gpt-4o": {Ref: "test/gpt-4o", ContextWindow: 90000}},
	)
	if err != nil {
		t.Fatalf("NewModelCatalog: %v", err)
	}
	if m, _ := both.Lookup("test/gpt-4o"); m.ContextWindow != 90000 {
		t.Errorf("flat entry did not win: context window = %d, want 90000", m.ContextWindow)
	}
}

// LookupModel falls back to DefaultModel where the catalog does not know the
// ref, and prefers the catalog where it does.
func TestLookupModelUsesTheCatalog(t *testing.T) {
	cat, err := ParseModelCatalog(testCatalogJSON())
	if err != nil {
		t.Fatalf("ParseModelCatalog: %v", err)
	}
	if m := LookupModel(cat, "anthropic/claude-opus-5-5"); m.API != agent.APIAnthropic {
		t.Errorf("LookupModel API = %s, want anthropic-messages", m.API)
	}
	if m := LookupModel(cat, "unknown/model"); m.API != agent.APIOpenAIChat || m.ContextWindow != DefaultContextWindow {
		t.Errorf("LookupModel fallback = %+v, want DefaultModel", m)
	}
}
