package agent

import (
	"context"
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

func testModelResolver() MapModelResolvers {
	return MapModelResolvers{
		"test": func(ctx context.Context, secrets common.SecretStore, name string) (ModelProvider, error) {
			return ModelProvider{LLM: stubLLM{}, Project: HistoryProjector{}}, nil
		},
	}
}

func TestCatalogResolverBuildsFromDefinition(t *testing.T) {
	ctx := context.Background()
	store := catalog.NewMemAgentStore()
	if err := store.CreateAgent(ctx, catalog.AgentDefinition{Name: "helper", SystemPrompt: "be helpful", Model: "test/m1"}); err != nil {
		t.Fatal(err)
	}
	r := NewCatalogResolver(store, nil, nil, nil, testModelResolver(), nil, nil)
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
	if err := store.CreateAgent(ctx, catalog.AgentDefinition{Name: "from-catalog", Model: "test/m1"}); err != nil {
		t.Fatal(err)
	}
	fixed := NewFixedResolver(nil) // errors: no agent given
	chain := ChainResolvers(fixed, NewCatalogResolver(store, nil, nil, nil, testModelResolver(), nil, nil))
	ag, err := chain.ResolveAgent(ctx, "from-catalog")
	if err != nil || ag == nil {
		t.Fatalf("chain = %v, %v; want the catalog agent", ag, err)
	}
	if _, err := chain.ResolveAgent(ctx, "nowhere"); err == nil {
		t.Error("unknown id was not an error")
	}
}
