package agent

import (
	"context"
	"fillbrunn.ai/kube-agent/inmeminfra/pkg/inmeminfra"
	"testing"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// MemStore satisfies the Store a Local runs on.
var _ Store = (*inmeminfra.MemStore)(nil)

func testProvider(llm LLM) LLM {
	return llm
}

func testDef() common.AgentDefinition {
	return common.AgentDefinition{Name: "test", Model: "fake/model"}
}

func newTestLocal(t *testing.T, llm LLM) *SynchronousAgent {
	t.Helper()
	return newTestLocalOpts(t, llm, testDef(), nil)
}

func newTestLocalOpts(t *testing.T, llm LLM, def common.AgentDefinition, opts []LocalOption) *SynchronousAgent {
	t.Helper()
	local, err := NewSynchronousAgent(context.Background(), inmeminfra.NewMemStore(), def, testProvider(llm), Sources{}, inmeminfra.NewMemMediaStoreProvider(), opts...)
	if err != nil {
		t.Fatalf("NewSynchronousAgent: %v", err)
	}
	return local
}

// Ask runs a round synchronously, so the history it returns already holds the
// arc the round opened, and the next Ask adds another arc to the same session.
func TestLocalAskRunsMultipleRoundsSynchronously(t *testing.T) {
	llm := &streamingLLM{
		pieces: []string{"an ", "answer"},
		reply:  &LLMResponse{ModelID: "fake", Content: "an answer"},
	}
	local := newTestLocal(t, llm)
	actor := users.Actor{UserID: "alice", TenantID: "acme"}

	h, err := local.Ask(context.Background(), "s1", "first question", actor)
	if err != nil {
		t.Fatalf("first Ask: %v", err)
	}
	if len(h.Arcs) != 1 {
		t.Fatalf("after one Ask the session holds %d arcs, want 1", len(h.Arcs))
	}
	if h.Arcs[0].Parts[0].Text != "first question" {
		t.Errorf("arc opened with %q, want the asked message", h.Arcs[0].Parts[0].Text)
	}
	if h.Arcs[0].Status() != history.ArcStatusDone {
		t.Errorf("arc is %s, want DONE — Ask returned before the round ended", h.Arcs[0].Status())
	}

	h, err = local.Ask(context.Background(), "s1", "second question", actor)
	if err != nil {
		t.Fatalf("second Ask: %v", err)
	}
	if len(h.Arcs) != 2 {
		t.Fatalf("after two Asks the session holds %d arcs, want 2", len(h.Arcs))
	}
	if h.Arcs[1].Parts[0].Text != "second question" {
		t.Errorf("second arc opened with %q, want the second message", h.Arcs[1].Parts[0].Text)
	}

	// History reads the same log back without an Ask.
	again, err := local.History(context.Background(), "s1")
	if err != nil {
		t.Fatalf("History: %v", err)
	}
	if len(again.Arcs) != 2 {
		t.Errorf("History holds %d arcs, want 2", len(again.Arcs))
	}
}

// Cancel records the withdrawal against the arc named, and the fast-path
// notification does not fail when nothing is watching.
func TestLocalCancelRecordsTheArc(t *testing.T) {
	llm := &streamingLLM{reply: &LLMResponse{ModelID: "fake", Content: "done"}}
	local := newTestLocal(t, llm)

	h, err := local.Ask(context.Background(), "s1", "work on this", users.Actor{UserID: "alice"})
	if err != nil {
		t.Fatalf("Ask: %v", err)
	}
	arcID := h.Arcs[0].ID
	if err := local.Cancel(context.Background(), "s1", arcID, "changed my mind"); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	h, err = local.History(context.Background(), "s1")
	if err != nil {
		t.Fatalf("History: %v", err)
	}
	if h.Arcs[0].Cancel == nil {
		t.Error("the arc carries no cancel after Cancel")
	}
}

// Compaction is functional in a Local: a round that finds compaction due
// writes COMPACTION_REQUESTED, the direct queue works the compaction inline,
// and the COMPACTED lands in the session's log. The definition names the
// method; no separate resolver is involved.
func TestLocalRunsCompactionInline(t *testing.T) {
	llm := &streamingLLM{reply: &LLMResponse{ModelID: "fake", Content: "an answer"}}
	def := testDef()
	def.Compaction = common.CompactionDefinition{Method: "prune", LowerBudget: 1} // any transcript is over budget
	local := newTestLocalOpts(t, llm, def, nil)

	if _, err := local.Ask(context.Background(), "s1", "a long question", users.Actor{UserID: "alice"}); err != nil {
		t.Fatalf("Ask: %v", err)
	}
	h, err := local.History(context.Background(), "s1")
	if err != nil {
		t.Fatalf("History: %v", err)
	}
	if h.LastCompaction == nil {
		t.Error("no compaction landed: the folded history carries no COMPACTED")
	}
}

// AnswerInterrupt writes the response, works the arc, and the history shows
// the interrupt answered and the arc resumed to its close.
func TestLocalAnswerInterrupt(t *testing.T) {
	llm := &streamingLLM{reply: &LLMResponse{ModelID: "fake", Content: "resumed"}}
	local := newTestLocal(t, llm)
	store := local.store
	sid := "s1"
	arcID := "arc-1"
	actor := users.Actor{UserID: "alice"}

	if _, err := store.Persist(context.Background(),
		&events.Event{SessionID: sid, AgentID: LocalAgentID, Typ: events.UserMessageEventType, CorrelationID: &arcID, Actor: actor,
			Payload: events.UserMessagePayload{Content: events.TextContent("hold on"), Actor: actor}},
		&events.Event{SessionID: sid, AgentID: LocalAgentID, Typ: events.InterruptEventType, CorrelationID: &arcID, Actor: actor,
			Payload: events.InterruptPayload{Reason: "may I restart the pod?"}},
	); err != nil {
		t.Fatalf("seed log: %v", err)
	}
	_, evs, _ := store.GetEventsForSession(context.Background(), sid, common.ReadOptions{})
	interruptID := evs[1].ID

	ctx := users.ContextWithActor(context.Background(), actor)
	h, err := local.AnswerInterrupt(ctx, sid, arcID, interruptID, "yes", false)
	if err != nil {
		t.Fatalf("AnswerInterrupt: %v", err)
	}
	if len(h.Arcs) != 1 || len(h.Arcs[0].Interrupts) != 1 {
		t.Fatalf("history holds %d arcs, want one arc with one interrupt", len(h.Arcs))
	}
	if got := h.Arcs[0].Interrupts[0].Status; got != history.InterruptAnswered {
		t.Errorf("interrupt status = %s, want ANSWERED", got)
	}
	if h.Arcs[0].Status() != history.ArcStatusDone {
		t.Errorf("arc status = %s, want DONE — the arc was not resumed", h.Arcs[0].Status())
	}
}

func TestNewSynchronousAgentRefusesIncompleteParts(t *testing.T) {
	llm := &streamingLLM{}
	def := testDef()
	if _, err := NewSynchronousAgent(context.Background(), nil, def, testProvider(llm), Sources{}, inmeminfra.NewMemMediaStoreProvider()); err == nil {
		t.Error("nil store accepted")
	}
	if _, err := NewSynchronousAgent(context.Background(), inmeminfra.NewMemStore(), common.AgentDefinition{}, testProvider(llm), Sources{}, inmeminfra.NewMemMediaStoreProvider()); err == nil {
		t.Error("unnamed definition accepted")
	}
	if _, err := NewSynchronousAgent(context.Background(), inmeminfra.NewMemStore(), def, nil, Sources{}, inmeminfra.NewMemMediaStoreProvider()); err == nil {
		t.Error("provider without a model accepted")
	}
	if _, err := NewSynchronousAgent(context.Background(), inmeminfra.NewMemStore(), def, testProvider(llm), Sources{}, nil); err == nil {
		t.Error("nil media store provider accepted")
	}
}
