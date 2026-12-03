package agent

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"fillbrunn.ai/kube-agent/proto/pkg/catalog"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

type stubLLM struct{}

func (stubLLM) StreamResponse(context.Context, *history.ModelTranscript, *LLMOptions, common.Sink[RawToken]) (*LLMResponse, error) {
	return &LLMResponse{}, nil
}
func (stubLLM) Response(ctx context.Context, t *history.ModelTranscript, o *LLMOptions) (*LLMResponse, error) {
	return stubLLM{}.StreamResponse(ctx, t, o, nil)
}

func testModelSources() map[string]ModelFactory {
	return map[string]ModelFactory{
		"test": func(ref ModelRef) (LLM, error) { return stubLLM{}, nil },
	}
}

func TestCatalogResolverBuildsFromDefinition(t *testing.T) {
	ctx := context.Background()
	store := catalog.NewMemAgentStore()
	cfg, _ := json.Marshal(AgentSettings{Model: ModelRef{Source: "test", Name: "m1"}})
	if err := store.CreateAgent(ctx, catalog.AgentDef{Name: "helper", SystemPrompt: "be helpful", Config: cfg}); err != nil {
		t.Fatal(err)
	}
	r := NewCatalogResolver(store, nil, nil, nil, testModelSources())
	ag, err := r.ResolveAgent(ctx, "helper")
	if err != nil {
		t.Fatalf("ResolveAgent: %v", err)
	}
	if ag == nil {
		t.Fatal("nil agent")
	}
	if _, err := r.ResolveAgent(ctx, "ghost"); !errors.Is(err, catalog.ErrNotFound) {
		t.Errorf("unknown id = %v, want ErrNotFound", err)
	}
}

func TestChainResolversFirstHitWins(t *testing.T) {
	ctx := context.Background()
	store := catalog.NewMemAgentStore()
	cfg, _ := json.Marshal(AgentSettings{Model: ModelRef{Source: "test", Name: "m1"}})
	if err := store.CreateAgent(ctx, catalog.AgentDef{Name: "from-catalog", Config: cfg}); err != nil {
		t.Fatal(err)
	}
	fixed := NewFixedResolver(nil) // errors: no agent given
	chain := ChainResolvers(fixed, NewCatalogResolver(store, nil, nil, nil, testModelSources()))
	ag, err := chain.ResolveAgent(ctx, "from-catalog")
	if err != nil || ag == nil {
		t.Fatalf("chain = %v, %v; want the catalog agent", ag, err)
	}
	if _, err := chain.ResolveAgent(ctx, "nowhere"); err == nil {
		t.Error("unknown id was not an error")
	}
}
