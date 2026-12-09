package agent

import (
	"context"
	"fillbrunn.ai/kube-agent/inmeminfra/pkg/inmeminfra"
	"sync/atomic"
	"testing"
	"time"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/proto/pkg/ingress"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

func newTestPooled(t *testing.T, llm LLM, def common.AgentDefinition, sources Sources, opts ...PoolOption) *PooledAgent {
	t.Helper()
	if def.Name == "" {
		def = testDef()
	}
	p, err := NewPooledAgent(context.Background(), inmeminfra.NewMemStore(), def, testProvider(llm), sources, inmeminfra.NewMemMediaStoreProvider(), opts...)
	if err != nil {
		t.Fatalf("NewPooledAgent: %v", err)
	}
	t.Cleanup(func() { _ = p.Stop() })
	return p
}

// blockingLLM signals on entered when a run reaches the model and then holds
// until release closes or the run's context ends, so a test can tell a run in
// flight from a settled one.
type blockingLLM struct {
	entered chan struct{}
	release chan struct{}
	reply   *LLMResponse
}

func newBlockingLLM(reply *LLMResponse) *blockingLLM {
	return &blockingLLM{
		entered: make(chan struct{}, 8),
		release: make(chan struct{}),
		reply:   reply,
	}
}

func (l *blockingLLM) Response(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) (*LLMResponse, error) {
	l.entered <- struct{}{}
	select {
	case <-l.release:
		return l.reply, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (l *blockingLLM) StreamResponse(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions, tokens common.Sink[Token]) (*LLMResponse, error) {
	return l.Response(ctx, t, opts)
}

func (l *blockingLLM) awaitEntered(t *testing.T, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		select {
		case <-l.entered:
		case <-time.After(10 * time.Second):
			t.Fatalf("only %d of %d runs reached the model", i, n)
		}
	}
}

// waitForArc polls the session's history until the arc satisfies pred.
func waitForArc(t *testing.T, p *PooledAgent, sessionID, arcID string, pred func(*history.Arc) bool) *history.History {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		h, err := p.History(context.Background(), sessionID)
		if err != nil {
			t.Fatalf("History: %v", err)
		}
		for _, a := range h.Arcs {
			if a.ID == arcID && pred(a) {
				return h
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("arc %s in session %s never reached the wanted state", arcID, sessionID)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Ask returns the arc's ID as soon as the item is queued, while the run is
// still in flight on the pool; the arc settles once the model is released.
func TestPooledAskReturnsWhileTheRunIsInFlight(t *testing.T) {
	llm := newBlockingLLM(&LLMResponse{ModelID: "fake", Content: "done"})
	p := newTestPooled(t, llm, common.AgentDefinition{}, Sources{}, WithPoolWorkers(2))
	actor := users.Actor{UserID: "alice", TenantID: "acme"}

	arcID, err := p.Ask(context.Background(), "s1", "work on this", actor)
	if err != nil {
		t.Fatalf("Ask: %v", err)
	}
	if arcID == "" {
		t.Fatal("Ask returned no arc ID")
	}
	llm.awaitEntered(t, 1)

	h, err := p.History(context.Background(), "s1")
	if err != nil {
		t.Fatalf("History: %v", err)
	}
	if len(h.Arcs) != 1 {
		t.Fatalf("session holds %d arcs, want 1", len(h.Arcs))
	}
	if h.Arcs[0].Status() == history.ArcStatusDone {
		t.Error("arc is DONE while the model is still blocked — Ask did not return early")
	}

	close(llm.release)
	waitForArc(t, p, "s1", arcID, func(a *history.Arc) bool { return a.Status() == history.ArcStatusDone })
}

// AskAndWait blocks until the arc's work item settles and returns the history
// the run left, the way SynchronousAgent.Ask does.
func TestPooledAskAndWaitReturnsTheSettledHistory(t *testing.T) {
	llm := &streamingLLM{
		pieces: []string{"an ", "answer"},
		reply:  &LLMResponse{ModelID: "fake", Content: "an answer"},
	}
	p := newTestPooled(t, llm, common.AgentDefinition{}, Sources{})

	h, err := p.AskAndWait(context.Background(), "s1", "a question", users.Actor{UserID: "alice"})
	if err != nil {
		t.Fatalf("AskAndWait: %v", err)
	}
	if len(h.Arcs) != 1 {
		t.Fatalf("session holds %d arcs, want 1", len(h.Arcs))
	}
	if h.Arcs[0].Status() != history.ArcStatusDone {
		t.Errorf("arc is %s, want DONE — AskAndWait returned before the run settled", h.Arcs[0].Status())
	}
	if h.Arcs[0].Parts[0].Text != "a question" {
		t.Errorf("arc opened with %q, want the asked message", h.Arcs[0].Parts[0].Text)
	}
}

// Arcs of different sessions are worked at the same time: both runs reach the
// model before either is released.
func TestPooledRunsArcsConcurrently(t *testing.T) {
	llm := newBlockingLLM(&LLMResponse{ModelID: "fake", Content: "done"})
	p := newTestPooled(t, llm, common.AgentDefinition{}, Sources{}, WithPoolWorkers(2))
	actor := users.Actor{UserID: "alice"}

	arc1, err := p.Ask(context.Background(), "s1", "one", actor)
	if err != nil {
		t.Fatalf("first Ask: %v", err)
	}
	arc2, err := p.Ask(context.Background(), "s2", "two", actor)
	if err != nil {
		t.Fatalf("second Ask: %v", err)
	}
	llm.awaitEntered(t, 2)

	close(llm.release)
	waitForArc(t, p, "s1", arc1, func(a *history.Arc) bool { return a.Status() == history.ArcStatusDone })
	waitForArc(t, p, "s2", arc2, func(a *history.Arc) bool { return a.Status() == history.ArcStatusDone })
}

// Cancel records the withdrawal against the arc and wakes the run holding it;
// the enqueued arc is then worked once more, so the cancel stays in the log.
func TestPooledCancelRecordsAgainstTheArc(t *testing.T) {
	llm := newBlockingLLM(&LLMResponse{ModelID: "fake", Content: "done"})
	p := newTestPooled(t, llm, common.AgentDefinition{}, Sources{})
	actor := users.Actor{UserID: "alice"}

	arcID, err := p.Ask(context.Background(), "s1", "work on this", actor)
	if err != nil {
		t.Fatalf("Ask: %v", err)
	}
	llm.awaitEntered(t, 1)

	ctx := users.ContextWithActor(context.Background(), actor)
	if err := p.Cancel(ctx, "s1", arcID, "changed my mind"); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	h := waitForArc(t, p, "s1", arcID, func(a *history.Arc) bool { return a.Cancel != nil })
	if len(h.Arcs) != 1 {
		t.Fatalf("session holds %d arcs, want 1", len(h.Arcs))
	}
}

// A round that finds compaction due enqueues the compaction on the same queue;
// the pool's compaction worker serves it and the COMPACTED lands in the log.
func TestPooledServesCompactionOffTheQueue(t *testing.T) {
	llm := &streamingLLM{reply: &LLMResponse{ModelID: "fake", Content: "an answer"}}
	def := testDef()
	def.Compaction = common.CompactionDefinition{Method: "prune", LowerBudget: 1} // any transcript is over budget
	p := newTestPooled(t, llm, def, Sources{})

	if _, err := p.AskAndWait(context.Background(), "s1", "a long question", users.Actor{UserID: "alice"}); err != nil {
		t.Fatalf("AskAndWait: %v", err)
	}
	// The compaction item settles after the arc's, so poll for it.
	deadline := time.Now().Add(10 * time.Second)
	for {
		h, err := p.History(context.Background(), "s1")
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

// AnswerInterrupt records the response and enqueues the arc; the pool resumes
// it and the history shows the interrupt answered and the arc done.
func TestPooledAnswerInterruptResumesTheArc(t *testing.T) {
	llm := &streamingLLM{reply: &LLMResponse{ModelID: "fake", Content: "resumed"}}
	p := newTestPooled(t, llm, common.AgentDefinition{}, Sources{})
	sid, arcID := "s1", "arc-1"
	actor := users.Actor{UserID: "alice"}

	if _, err := p.store.Persist(context.Background(),
		&events.Event{SessionID: sid, AgentID: p.agentID, Typ: events.UserMessageEventType, CorrelationID: &arcID, Actor: actor,
			Payload: events.UserMessagePayload{Content: events.TextContent("hold on"), Actor: actor}},
		&events.Event{SessionID: sid, AgentID: p.agentID, Typ: events.InterruptEventType, CorrelationID: &arcID, Actor: actor,
			Payload: events.InterruptPayload{Reason: "may I restart the pod?"}},
	); err != nil {
		t.Fatalf("seed log: %v", err)
	}
	_, evs, err := p.store.GetEventsForSession(context.Background(), sid, common.ReadOptions{})
	if err != nil {
		t.Fatalf("read log: %v", err)
	}
	interruptID := evs[1].ID

	ctx := users.ContextWithActor(context.Background(), actor)
	if err := p.AnswerInterrupt(ctx, sid, arcID, interruptID, "yes", false); err != nil {
		t.Fatalf("AnswerInterrupt: %v", err)
	}
	waitForArc(t, p, sid, arcID, func(a *history.Arc) bool {
		return a.Status() == history.ArcStatusDone &&
			len(a.Interrupts) == 1 && a.Interrupts[0].Status == history.InterruptAnswered
	})
}

// stubTaskSource is the one task source a test definition names: it holds the
// kind's metadata and launches tasks by recording nothing — the launch is
// under way by definition.
type stubTaskSource struct {
	meta *common.TaskRegistry
}

func (s *stubTaskSource) All() []common.TaskMetadata {
	names := s.meta.Names()
	kinds := make([]common.TaskMetadata, 0, len(names))
	for _, name := range names {
		if meta, ok := s.meta.Get(name); ok {
			kinds = append(kinds, meta)
		}
	}
	return kinds
}

func (s *stubTaskSource) Get(name string) (common.TaskMetadata, bool) { return s.meta.Get(name) }

func (s *stubTaskSource) Start(_ context.Context, _ string, ref common.TaskRef, _ any) (*common.TaskLaunch, error) {
	return &common.TaskLaunch{ExternalRef: ref.ID}, nil
}

func (s *stubTaskSource) Cancel(context.Context, common.TaskAddress, string) error { return nil }

func (s *stubTaskSource) ProvideInput(context.Context, common.TaskAddress, string, string) error {
	return nil
}

// countingLLM counts the runs that reach the model.
type countingLLM struct {
	streamingLLM
	calls atomic.Int32
}

func (l *countingLLM) Response(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) (*LLMResponse, error) {
	l.calls.Add(1)
	return l.streamingLLM.Response(ctx, t, opts)
}

func (l *countingLLM) StreamResponse(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions, tokens common.Sink[Token]) (*LLMResponse, error) {
	l.calls.Add(1)
	return l.streamingLLM.StreamResponse(ctx, t, opts, tokens)
}

// The task ingress is built inside the agent over its own queue: a report a
// task files lands in the log and the arc it opens is worked by the pool, not
// by whoever reported.
func TestPooledWiresTaskReportsToItsQueue(t *testing.T) {
	llm := &countingLLM{streamingLLM: streamingLLM{reply: &LLMResponse{ModelID: "fake", Content: "the audit found 3 things"}}}
	registry := common.NewTaskRegistry()
	if err := registry.RegisterTask(common.TaskMetadata{Name: "audit", Description: "audit the cluster"}); err != nil {
		t.Fatalf("RegisterTask: %v", err)
	}
	src := &stubTaskSource{meta: registry}
	def := testDef()
	def.Tasks = []common.TaskBinding{{Source: "local", Name: "audit"}}
	sources := Sources{Tasks: map[string]TaskSource{"local": src}}
	p := newTestPooled(t, llm, def, sources, WithPoolTaskController(src))

	if p.Reports() == nil {
		t.Fatal("the definition names a task source but no reports ingress was built")
	}

	// Seed a session whose arc invoked the task and answered without waiting.
	sid, arc := "s1", "arc-1"
	actor := users.Actor{UserID: "alice", TenantID: "acme"}
	if _, err := p.store.Persist(context.Background(),
		&events.Event{SessionID: sid, AgentID: p.agentID, Typ: events.UserMessageEventType, CorrelationID: &arc, Actor: actor,
			Payload: events.UserMessagePayload{Content: events.TextContent("audit the cluster"), Actor: actor}},
		&events.Event{SessionID: sid, AgentID: p.agentID, ID: "msg-1", Typ: events.AssistantMessageEventType, CorrelationID: &arc,
			Payload: events.AssistantMessagePayload{ModelID: "fake", Content: "starting the audit"}},
		&events.Event{SessionID: sid, AgentID: p.agentID, ID: "task-1", Typ: events.AsyncTaskInvokeEventType, CorrelationID: &arc,
			Actor: actor, Payload: events.AsyncTaskInvokePayload{TaskName: "audit", Actor: actor}},
	); err != nil {
		t.Fatalf("seed log: %v", err)
	}

	report := ingress.TaskReport{
		Kind:    ingress.TaskReportCompleted,
		Outcome: events.AsyncTaskOutcomeSuccess,
		Result:  "3 findings",
	}
	if err := p.Reports().Report(context.Background(), common.TaskRef{SessionID: sid, ID: "task-1"}, p.agentID, report); err != nil {
		t.Fatalf("Report: %v", err)
	}

	// The report opened an arc and handed it to the pool's queue; the run
	// reaching the model is what proves the pool served it.
	deadline := time.Now().Add(10 * time.Second)
	for llm.calls.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("no run reached the model: the pool never worked the reported arc")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Stop shuts the pool down and waits for it; a settled session stays readable
// afterwards, and a second Stop is a no-op.
func TestPooledStopShutsThePoolDown(t *testing.T) {
	llm := &streamingLLM{reply: &LLMResponse{ModelID: "fake", Content: "done"}}
	p, err := NewPooledAgent(context.Background(), inmeminfra.NewMemStore(), testDef(), testProvider(llm), Sources{}, inmeminfra.NewMemMediaStoreProvider())
	if err != nil {
		t.Fatalf("NewPooledAgent: %v", err)
	}
	if _, err := p.AskAndWait(context.Background(), "s1", "a question", users.Actor{UserID: "alice"}); err != nil {
		t.Fatalf("AskAndWait: %v", err)
	}
	if err := p.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := p.Stop(); err != nil {
		t.Fatalf("second Stop: %v", err)
	}
	h, err := p.History(context.Background(), "s1")
	if err != nil {
		t.Fatalf("History after Stop: %v", err)
	}
	if len(h.Arcs) != 1 || h.Arcs[0].Status() != history.ArcStatusDone {
		t.Errorf("after Stop the session holds %d arcs, want 1 done arc", len(h.Arcs))
	}
}
