package ready

import (
	"context"
	"testing"
	"time"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
	"fillbrunn.ai/kube-agent/catalog/pkg/catalog"
	"fillbrunn.ai/kube-agent/inmeminfra/pkg/inmeminfra"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// newTestPool builds a pool over in-memory infrastructure. A nil cancels is
// passed where a test wants the pool to run without cancel watching.
func newTestPool(t *testing.T, llm agent.LLM, spec Spec, workers int, cancels agent.CancelWatcher) *QueueWorkerPool {
	t.Helper()
	if workers <= 0 {
		workers = 2
	}
	p, err := NewQueueWorkerPool(context.Background(), inmeminfra.NewMemWorkQueue(), inmeminfra.NewMemStore(), spec, agent.FixedLLMResolver(llm), inmeminfra.NewMemMediaStoreProvider(), inmeminfra.NewMemArcLease(), inmeminfra.NewMemSessionLease(), cancels, workers)
	if err != nil {
		t.Fatalf("NewQueueWorkerPool: %v", err)
	}
	t.Cleanup(func() { _ = p.Stop() })
	return p
}

// enqueueArc persists the message that opens a new arc and enqueues it, the
// way a producer in front of the pool does.
func enqueueArc(t *testing.T, p *QueueWorkerPool, sessionID, message string, actor users.Actor) string {
	t.Helper()
	ctx := context.Background()
	arcID := common.NewEventID()
	stored, err := p.core.persistor.Persist(ctx, &events.Event{
		SessionID:     sessionID,
		AgentID:       "test",
		Typ:           events.UserMessageEventType,
		CorrelationID: &arcID,
		Actor:         actor,
		Payload:       events.UserMessagePayload{Content: events.TextContent(message), Actor: actor},
	})
	if err != nil {
		t.Fatalf("persist opening: %v", err)
	}
	ref := common.ArcRef{SessionID: sessionID, ArcID: arcID}
	if err := p.queue.Enqueue(ctx, ref, "test", stored[0].Seq); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	return arcID
}

// historyOf folds the session's log the way the pool's producers read it back.
func historyOf(p *QueueWorkerPool) func(context.Context, string) (*history.History, error) {
	return func(ctx context.Context, sessionID string) (*history.History, error) {
		snap, evs, err := p.core.store.GetEventsForSession(ctx, sessionID, common.ReadOptions{After: -1})
		if err != nil {
			return nil, err
		}
		return common.FoldEvents(snap, evs)
	}
}

// An arc a producer enqueues onto the queue is worked by the pool and settles
// in the store. The pool is built with a nil cancel watcher: that is allowed.
func TestQueueWorkerPoolWorksEnqueuedArcs(t *testing.T) {
	llm := &fakeLLM{
		pieces: []string{"an ", "answer"},
		reply:  &agent.LLMResponse{ModelID: "fake", Content: "an answer"},
	}
	p := newTestPool(t, llm, testSpec(), 2, nil)
	actor := users.Actor{UserID: "alice", TenantID: "acme"}

	arcID := enqueueArc(t, p, "s1", "a question", actor)
	h := waitForArc(t, historyOf(p), "s1", arcID, func(a *history.Arc) bool { return a.Status() == history.ArcStatusDone })
	if h.Arcs[0].Parts[0].Text != "a question" {
		t.Errorf("arc opened with %q, want the enqueued message", h.Arcs[0].Parts[0].Text)
	}
}

// The inner workers run in parallel: with three of them, three arcs are in
// flight at the model at the same time, which one shared worker could not do.
func TestQueueWorkerPoolRunsInnerWorkersInParallel(t *testing.T) {
	llm := newBlockingLLM(&agent.LLMResponse{ModelID: "fake", Content: "done"})
	p := newTestPool(t, llm, testSpec(), 3, nil)
	actor := users.Actor{UserID: "alice"}

	arc1 := enqueueArc(t, p, "s1", "one", actor)
	arc2 := enqueueArc(t, p, "s2", "two", actor)
	arc3 := enqueueArc(t, p, "s3", "three", actor)
	llm.awaitEntered(t, 3)

	close(llm.release)
	for sid, arc := range map[string]string{"s1": arc1, "s2": arc2, "s3": arc3} {
		waitForArc(t, historyOf(p), sid, arc, func(a *history.Arc) bool { return a.Status() == history.ArcStatusDone })
	}
}

// Every inner worker is general-purpose: a compaction item the queue hands
// out is served by an inner worker's own compaction worker, and the COMPACTED
// lands in the log.
func TestQueueWorkerPoolServesCompaction(t *testing.T) {
	llm := &fakeLLM{reply: &agent.LLMResponse{ModelID: "fake", Content: "an answer"}}
	spec := testSpec()
	spec.Compaction = catalog.CompactionDefinition{Method: "prune", LowerBudget: 1} // any transcript is over budget
	p := newTestPool(t, llm, spec, 2, nil)

	enqueueArc(t, p, "s1", "a long question", users.Actor{UserID: "alice"})
	deadline := time.Now().Add(10 * time.Second)
	for {
		h, err := historyOf(p)(context.Background(), "s1")
		if err != nil {
			t.Fatalf("History: %v", err)
		}
		if h.LastCompaction != nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("no compaction landed: the folded history carries no COMPACTED")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestNewQueueWorkerPoolRefusesIncompleteParts(t *testing.T) {
	llm := &fakeLLM{}
	spec := testSpec()
	queue := inmeminfra.NewMemWorkQueue()
	store := inmeminfra.NewMemStore()
	models := agent.FixedLLMResolver(llm)
	media := inmeminfra.NewMemMediaStoreProvider()
	arcLease := inmeminfra.NewMemArcLease()
	sessionLease := inmeminfra.NewMemSessionLease()

	if _, err := NewQueueWorkerPool(context.Background(), nil, store, spec, models, media, arcLease, sessionLease, nil, 1); err == nil {
		t.Error("nil queue accepted")
	}
	if _, err := NewQueueWorkerPool(context.Background(), queue, store, spec, models, media, nil, sessionLease, nil, 1); err == nil {
		t.Error("nil arc lease accepted")
	}
	if _, err := NewQueueWorkerPool(context.Background(), queue, store, spec, models, media, arcLease, nil, nil, 1); err == nil {
		t.Error("nil session lease accepted")
	}
	if _, err := NewQueueWorkerPool(context.Background(), queue, store, spec, models, media, arcLease, sessionLease, nil, 0); err == nil {
		t.Error("zero workers accepted")
	}
	if _, err := NewQueueWorkerPool(context.Background(), queue, nil, spec, models, media, arcLease, sessionLease, nil, 1); err == nil {
		t.Error("nil store accepted")
	}
}

// Stop shuts the pool down and waits for it; a settled session stays readable
// afterwards, and a second Stop is a no-op.
func TestQueueWorkerPoolStopDrainsAndIsIdempotent(t *testing.T) {
	llm := &fakeLLM{reply: &agent.LLMResponse{ModelID: "fake", Content: "done"}}
	p := newTestPool(t, llm, testSpec(), 2, nil)

	arcID := enqueueArc(t, p, "s1", "a question", users.Actor{UserID: "alice"})
	waitForArc(t, historyOf(p), "s1", arcID, func(a *history.Arc) bool { return a.Status() == history.ArcStatusDone })

	if err := p.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := p.Stop(); err != nil {
		t.Fatalf("second Stop: %v", err)
	}
	h, err := historyOf(p)(context.Background(), "s1")
	if err != nil {
		t.Fatalf("History after Stop: %v", err)
	}
	if len(h.Arcs) != 1 || h.Arcs[0].Status() != history.ArcStatusDone {
		t.Errorf("after Stop the session holds %d arcs, want 1 done arc", len(h.Arcs))
	}
}
