package agent

import (
	"context"
	"errors"
	"testing"

	"fillbrunn.ai/kube-agent/inmeminfra/pkg/inmeminfra"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

func TestWorkRefusesAnItemNamingNoAgent(t *testing.T) {
	llm := &scriptedLLM{}
	agent, err := NewAgentLoop(nil)
	if err != nil {
		t.Fatalf("NewAgentLoop: %v", err)
	}
	lease := inmeminfra.NewMemArcLease()
	worker, err := NewArcWorker(&logStore{}, &logStore{}, NewFixedResolverFromLoop(agent), lease, inmeminfra.NewMemMediaStoreProvider(), fixedModels(llm), nil)
	if err != nil {
		t.Fatalf("NewArcWorker: %v", err)
	}

	if _, err := worker.Work(context.Background(), testRef(), "", 0); err == nil {
		t.Error("a work item naming no agent was accepted")
	}
	// The refusal came before the lease, so the arc is free to whoever names
	// an agent.
	if release, ok, err := lease.Acquire(context.Background(), testRef()); err != nil || !ok {
		t.Errorf("the refused item left the arc held: ok=%v err=%v", ok, err)
	} else {
		release()
	}
}

// Everything a run writes carries the agent the work item named, which is the
// whole of how the log learns who added what: the agent itself never knows.
func TestARunStampsItsEventsWithTheWorkItemsAgent(t *testing.T) {
	store := runningTaskStore(t)
	llm := &scriptedLLM{replies: []*LLMResponse{{ModelID: "gpt-5", Content: "done"}}}
	agent, err := NewAgentLoop(nil)
	if err != nil {
		t.Fatalf("NewAgentLoop: %v", err)
	}
	worker, err := NewArcWorker(store, store, NewFixedResolverFromLoop(agent), inmeminfra.NoopLease{}, inmeminfra.NewMemMediaStoreProvider(), fixedModels(llm), nil)
	if err != nil {
		t.Fatalf("NewArcWorker: %v", err)
	}

	if _, err := worker.Work(context.Background(), testRef(), testAgentID, 0); err != nil {
		t.Fatalf("Work: %v", err)
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.events) == 0 {
		t.Fatal("the run wrote nothing")
	}
	for _, ev := range store.events {
		if ev.AgentID != testAgentID {
			t.Errorf("event %s carries agent %q, want %q", ev.ID, ev.AgentID, testAgentID)
		}
	}
}

// The resolver is asked only once the arc is held, so a resolver that cannot
// build the agent fails a worker that owns the arc, not one queued behind
// somebody else.
type refusingResolver struct{ err error }

func (r refusingResolver) ResolveModel(context.Context, string, users.Actor, common.MediaStore) (LLM, error) {
	return nil, r.err
}

func (r refusingResolver) ResolveAgent(context.Context, string) (AgentSpec, error) {
	return AgentSpec{}, r.err
}

func TestAnUnresolvableAgentFailsTheWork(t *testing.T) {
	worker, err := NewArcWorker(&logStore{}, &logStore{}, refusingResolver{err: errors.New("no such definition")}, inmeminfra.NoopLease{}, inmeminfra.NewMemMediaStoreProvider(), fixedModels(&scriptedLLM{}), nil)
	if err != nil {
		t.Fatalf("NewArcWorker: %v", err)
	}
	if _, err := worker.Work(context.Background(), testRef(), testAgentID, 0); err == nil {
		t.Error("a work item naming an unresolvable agent was accepted")
	}
}

// actorRecordingResolver answers with a fixed agent and records the actor it
// was resolved under, so a test can see whose arc the worker put on the
// context.
type actorRecordingResolver struct {
	spec AgentSpec
	got  users.Actor
}

func (r *actorRecordingResolver) ResolveAgent(ctx context.Context, _ string) (AgentSpec, error) {
	r.got = users.ActorFrom(ctx)
	return r.spec, nil
}

// The worker derives the arc's actor from the log — a queued item's context
// carries none — and puts it on the context before resolving the agent, so
// the agent's build (MCP/A2A auth) and the run resolve per-actor credentials.
func TestWorkPutsTheArcsActorOnTheContextForTheResolver(t *testing.T) {
	store := &logStore{}
	actor := users.Actor{UserID: "alice", TenantID: "acme"}
	arc := testArcID
	if _, err := store.Persist(context.Background(), &events.Event{
		SessionID: testSessionID, Typ: events.UserMessageEventType, CorrelationID: &arc, Actor: actor,
		Payload: events.UserMessagePayload{Content: events.TextContent("hi"), Actor: actor},
	}); err != nil {
		t.Fatalf("persist: %v", err)
	}
	agent, err := NewAgentLoop(nil)
	if err != nil {
		t.Fatalf("NewAgentLoop: %v", err)
	}
	resolver := &actorRecordingResolver{spec: AgentSpec{Config: agent.Config()}}
	llm := &scriptedLLM{replies: []*LLMResponse{{ModelID: "gpt-5", Content: "done"}}}
	worker, err := NewArcWorker(store, store, resolver, inmeminfra.NoopLease{}, inmeminfra.NewMemMediaStoreProvider(), fixedModels(llm), nil)
	if err != nil {
		t.Fatalf("NewArcWorker: %v", err)
	}
	if _, err := worker.Work(context.Background(), testRef(), testAgentID, 0); err != nil {
		t.Fatalf("Work: %v", err)
	}
	if resolver.got != actor {
		t.Errorf("resolver saw actor %+v on the context, want the arc's %+v", resolver.got, actor)
	}
}

// The file resolver answers every id with the same agent, and reads the file
// again only once it changed.
func TestNewArcWorkerRefusesANilLease(t *testing.T) {
	store := &logStore{}
	llm := &scriptedLLM{replies: []*LLMResponse{{ModelID: "gpt-5", Content: "done"}}}
	ag, err := NewAgentLoop(nil)
	if err != nil {
		t.Fatalf("NewAgentLoop: %v", err)
	}
	if _, err := NewArcWorker(store, store, NewFixedResolverFromLoop(ag), nil, inmeminfra.NewMemMediaStoreProvider(), fixedModels(llm), nil); err == nil {
		t.Fatal("NewArcWorker with a nil lease succeeded, want a refusal")
	}
}

// recordingSecrets records the actor and key of every Get, so a test can see
func TestChainResolversFirstHitWins(t *testing.T) {
	ag, err := NewAgentLoop(nil)
	if err != nil {
		t.Fatalf("NewAgentLoop: %v", err)
	}
	// The first resolver has no agent and errors; the second's agent wins.
	chain := ChainResolvers(NewFixedResolver(AgentSpec{}), NewFixedResolverFromLoop(ag))
	got, err := chain.ResolveAgent(context.Background(), "any")
	if err != nil || got.Config != ag.Config() {
		t.Fatalf("chain = %v, %v; want the second resolver's spec", got, err)
	}
	if _, err := ChainResolvers(NewFixedResolver(AgentSpec{})).ResolveAgent(context.Background(), "any"); err == nil {
		t.Error("a chain whose resolvers all fail was not an error")
	}
}
