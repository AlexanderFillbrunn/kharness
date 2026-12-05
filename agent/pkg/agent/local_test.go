package agent

import (
	"context"
	"testing"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// MemStore satisfies the Store a Local runs on.
var _ Store = (*common.MemStore)(nil)

func newTestLocal(t *testing.T, llm LLM) *Local {
	t.Helper()
	ag, err := NewAgent(nil, nil, ModelProvider{LLM: llm, Project: HistoryProjector{}})
	if err != nil {
		t.Fatalf("NewAgent: %v", err)
	}
	local, err := NewLocal(context.Background(), common.NewMemStore(), NewFixedResolver(ag), "test-agent")
	if err != nil {
		t.Fatalf("NewLocal: %v", err)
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
	if h.Arcs[0].Content != "first question" {
		t.Errorf("arc opened with %q, want the asked message", h.Arcs[0].Content)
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
	if h.Arcs[1].Content != "second question" {
		t.Errorf("second arc opened with %q, want the second message", h.Arcs[1].Content)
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

func TestNewLocalRefusesIncompleteParts(t *testing.T) {
	ag, err := NewAgent(nil, nil, ModelProvider{LLM: &streamingLLM{}, Project: HistoryProjector{}})
	if err != nil {
		t.Fatalf("NewAgent: %v", err)
	}
	if _, err := NewLocal(context.Background(), nil, NewFixedResolver(ag), "a"); err == nil {
		t.Error("nil store accepted")
	}
	if _, err := NewLocal(context.Background(), common.NewMemStore(), nil, "a"); err == nil {
		t.Error("nil resolver accepted")
	}
	if _, err := NewLocal(context.Background(), common.NewMemStore(), NewFixedResolver(ag), ""); err == nil {
		t.Error("empty agent ID accepted")
	}
}
