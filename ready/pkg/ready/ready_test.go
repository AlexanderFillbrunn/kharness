package ready

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
	"fillbrunn.ai/kube-agent/catalog/pkg/catalog"
	"fillbrunn.ai/kube-agent/inmeminfra/pkg/inmeminfra"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/proto/pkg/ingress"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// MemStore satisfies the Store a ready agent runs on.
var _ Store = (*inmeminfra.MemStore)(nil)

// fakeLLM answers with a scripted reply, streaming pieces when set.
type fakeLLM struct {
	pieces []string
	reply  *agent.LLMResponse
}

func (l *fakeLLM) StreamResponse(ctx context.Context, _ *history.ModelTranscript, _ *agent.LLMOptions, tokens common.Sink[agent.Token]) (*agent.LLMResponse, error) {
	for i, piece := range l.pieces {
		tokens.Consume(ctx, agent.Token{Content: piece, Seq: i})
	}
	return l.reply, nil
}

func (l *fakeLLM) Response(ctx context.Context, t *history.ModelTranscript, opts *agent.LLMOptions) (*agent.LLMResponse, error) {
	return l.StreamResponse(ctx, t, opts, common.SinkFromFunc(func(context.Context, ...agent.Token) {}))
}

// blockingLLM signals on entered when a run reaches the model and then holds
// until release closes or the run's context ends, so a test can tell a run in
// flight from a settled one.
type blockingLLM struct {
	entered chan struct{}
	release chan struct{}
	reply   *agent.LLMResponse
}

func newBlockingLLM(reply *agent.LLMResponse) *blockingLLM {
	return &blockingLLM{
		entered: make(chan struct{}, 8),
		release: make(chan struct{}),
		reply:   reply,
	}
}

func (l *blockingLLM) Response(ctx context.Context, _ *history.ModelTranscript, _ *agent.LLMOptions) (*agent.LLMResponse, error) {
	l.entered <- struct{}{}
	select {
	case <-l.release:
		return l.reply, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (l *blockingLLM) StreamResponse(ctx context.Context, t *history.ModelTranscript, opts *agent.LLMOptions, _ common.Sink[agent.Token]) (*agent.LLMResponse, error) {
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

func testSpec() Spec {
	return Spec{Model: "fake/model"}
}

func newTestSync(t *testing.T, llm agent.LLM, spec Spec) *SynchronousAgent {
	t.Helper()
	s, err := NewSynchronousAgent(context.Background(), inmeminfra.NewMemStore(), spec, agent.FixedLLMResolver(llm), inmeminfra.NewMemMediaStoreProvider())
	if err != nil {
		t.Fatalf("NewSynchronousAgent: %v", err)
	}
	return s
}

func newTestPooled(t *testing.T, llm agent.LLM, spec Spec, workers int) *PooledAgent {
	t.Helper()
	if workers <= 0 {
		workers = 2
	}
	p, err := NewPooledAgent(context.Background(), inmeminfra.NewMemStore(), spec, agent.FixedLLMResolver(llm), inmeminfra.NewMemMediaStoreProvider(), workers)
	if err != nil {
		t.Fatalf("NewPooledAgent: %v", err)
	}
	t.Cleanup(func() { _ = p.Stop() })
	return p
}

// waitForArc polls the session's history until the arc satisfies pred.
func waitForArc(t *testing.T, h func(context.Context, string) (*history.History, error), sessionID, arcID string, pred func(*history.Arc) bool) *history.History {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		h, err := h(context.Background(), sessionID)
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

// Ask runs a round synchronously, so the history it returns already holds the
// arc the round opened, and the next Ask adds another arc to the same session.
func TestSynchronousAskRunsMultipleRoundsSynchronously(t *testing.T) {
	llm := &fakeLLM{
		pieces: []string{"an ", "answer"},
		reply:  &agent.LLMResponse{ModelID: "fake", Content: "an answer"},
	}
	s := newTestSync(t, llm, testSpec())
	actor := users.Actor{UserID: "alice", TenantID: "acme"}

	h, err := s.Ask(context.Background(), "s1", "first question", actor)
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

	h, err = s.Ask(context.Background(), "s1", "second question", actor)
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
	again, err := s.History(context.Background(), "s1")
	if err != nil {
		t.Fatalf("History: %v", err)
	}
	if len(again.Arcs) != 2 {
		t.Errorf("History holds %d arcs, want 2", len(again.Arcs))
	}
}

// Cancel records the withdrawal against the arc named, and the fast-path
// notification does not fail when nothing is watching.
func TestSynchronousCancelRecordsTheArc(t *testing.T) {
	llm := &fakeLLM{reply: &agent.LLMResponse{ModelID: "fake", Content: "done"}}
	s := newTestSync(t, llm, testSpec())

	h, err := s.Ask(context.Background(), "s1", "work on this", users.Actor{UserID: "alice"})
	if err != nil {
		t.Fatalf("Ask: %v", err)
	}
	arcID := h.Arcs[0].ID
	if err := s.Cancel(context.Background(), "s1", arcID, "changed my mind"); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	h, err = s.History(context.Background(), "s1")
	if err != nil {
		t.Fatalf("History: %v", err)
	}
	if h.Arcs[0].Cancel == nil {
		t.Error("the arc carries no cancel after Cancel")
	}
}

// Compaction is functional in a synchronous agent: a round that finds
// compaction due writes COMPACTION_REQUESTED, the direct queue works the
// compaction inline, and the COMPACTED lands in the session's log.
func TestSynchronousRunsCompactionInline(t *testing.T) {
	llm := &fakeLLM{reply: &agent.LLMResponse{ModelID: "fake", Content: "an answer"}}
	spec := testSpec()
	spec.Compaction = catalog.CompactionDefinition{Method: "prune", LowerBudget: 1} // any transcript is over budget
	s := newTestSync(t, llm, spec)

	if _, err := s.Ask(context.Background(), "s1", "a long question", users.Actor{UserID: "alice"}); err != nil {
		t.Fatalf("Ask: %v", err)
	}
	h, err := s.History(context.Background(), "s1")
	if err != nil {
		t.Fatalf("History: %v", err)
	}
	if h.LastCompaction == nil {
		t.Error("no compaction landed: the folded history carries no COMPACTED")
	}
}

// AnswerInterrupt writes the response, works the arc, and the history shows
// the interrupt answered and the arc resumed to its close.
func TestSynchronousAnswerInterrupt(t *testing.T) {
	llm := &fakeLLM{reply: &agent.LLMResponse{ModelID: "fake", Content: "resumed"}}
	s := newTestSync(t, llm, testSpec())
	store := s.core.store
	sid := "s1"
	arcID := "arc-1"
	actor := users.Actor{UserID: "alice"}

	if _, err := store.Persist(context.Background(),
		&events.Event{SessionID: sid, AgentID: SynchronousAgentID, Typ: events.UserMessageEventType, CorrelationID: &arcID, Actor: actor,
			Payload: events.UserMessagePayload{Content: events.TextContent("hold on"), Actor: actor}},
		&events.Event{SessionID: sid, AgentID: SynchronousAgentID, Typ: events.InterruptEventType, CorrelationID: &arcID, Actor: actor,
			Payload: events.InterruptPayload{Reason: "may I restart the pod?"}},
	); err != nil {
		t.Fatalf("seed log: %v", err)
	}
	_, evs, _ := store.GetEventsForSession(context.Background(), sid, common.ReadOptions{After: -1})
	interruptID := evs[1].ID

	ctx := users.ContextWithActor(context.Background(), actor)
	h, err := s.AnswerInterrupt(ctx, sid, arcID, interruptID, "yes", false)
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
	llm := &fakeLLM{}
	spec := testSpec()
	if _, err := NewSynchronousAgent(context.Background(), nil, spec, agent.FixedLLMResolver(llm), inmeminfra.NewMemMediaStoreProvider()); err == nil {
		t.Error("nil store accepted")
	}
	if _, err := NewSynchronousAgent(context.Background(), inmeminfra.NewMemStore(), Spec{}, agent.FixedLLMResolver(llm), inmeminfra.NewMemMediaStoreProvider()); err == nil {
		t.Error("spec naming no model accepted")
	}
	if _, err := NewSynchronousAgent(context.Background(), inmeminfra.NewMemStore(), spec, nil, inmeminfra.NewMemMediaStoreProvider()); err == nil {
		t.Error("nil model resolver accepted")
	}
	if _, err := NewSynchronousAgent(context.Background(), inmeminfra.NewMemStore(), spec, agent.FixedLLMResolver(llm), nil); err == nil {
		t.Error("nil media store provider accepted")
	}
}

// Ask returns the arc's ID as soon as the item is queued, while the run is
// still in flight on the pool; the arc settles once the model is released.
func TestPooledAskReturnsWhileTheRunIsInFlight(t *testing.T) {
	llm := newBlockingLLM(&agent.LLMResponse{ModelID: "fake", Content: "done"})
	p := newTestPooled(t, llm, testSpec(), 2)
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
	waitForArc(t, p.History, "s1", arcID, func(a *history.Arc) bool { return a.Status() == history.ArcStatusDone })
}

// AskAndWait blocks until the arc's work item settles and returns the history
// the run left, the way SynchronousAgent.Ask does.
func TestPooledAskAndWaitReturnsTheSettledHistory(t *testing.T) {
	llm := &fakeLLM{
		pieces: []string{"an ", "answer"},
		reply:  &agent.LLMResponse{ModelID: "fake", Content: "an answer"},
	}
	p := newTestPooled(t, llm, testSpec(), 0)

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
	llm := newBlockingLLM(&agent.LLMResponse{ModelID: "fake", Content: "done"})
	p := newTestPooled(t, llm, testSpec(), 2)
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
	waitForArc(t, p.History, "s1", arc1, func(a *history.Arc) bool { return a.Status() == history.ArcStatusDone })
	waitForArc(t, p.History, "s2", arc2, func(a *history.Arc) bool { return a.Status() == history.ArcStatusDone })
}

// Cancel records the withdrawal against the arc and wakes the run holding it;
// the enqueued arc is then worked once more, so the cancel stays in the log.
func TestPooledCancelRecordsAgainstTheArc(t *testing.T) {
	llm := newBlockingLLM(&agent.LLMResponse{ModelID: "fake", Content: "done"})
	p := newTestPooled(t, llm, testSpec(), 0)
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
	h := waitForArc(t, p.History, "s1", arcID, func(a *history.Arc) bool { return a.Cancel != nil })
	if len(h.Arcs) != 1 {
		t.Fatalf("session holds %d arcs, want 1", len(h.Arcs))
	}
}

// A round that finds compaction due enqueues the compaction on the same queue;
// the pool's compaction worker serves it and the COMPACTED lands in the log.
func TestPooledServesCompactionOffTheQueue(t *testing.T) {
	llm := &fakeLLM{reply: &agent.LLMResponse{ModelID: "fake", Content: "an answer"}}
	spec := testSpec()
	spec.Compaction = catalog.CompactionDefinition{Method: "prune", LowerBudget: 1} // any transcript is over budget
	p := newTestPooled(t, llm, spec, 0)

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
	llm := &fakeLLM{reply: &agent.LLMResponse{ModelID: "fake", Content: "resumed"}}
	p := newTestPooled(t, llm, testSpec(), 0)
	sid, arcID := "s1", "arc-1"
	actor := users.Actor{UserID: "alice"}

	if _, err := p.core.persistor.Persist(context.Background(),
		&events.Event{SessionID: sid, AgentID: PooledAgentID, Typ: events.UserMessageEventType, CorrelationID: &arcID, Actor: actor,
			Payload: events.UserMessagePayload{Content: events.TextContent("hold on"), Actor: actor}},
		&events.Event{SessionID: sid, AgentID: PooledAgentID, Typ: events.InterruptEventType, CorrelationID: &arcID, Actor: actor,
			Payload: events.InterruptPayload{Reason: "may I restart the pod?"}},
	); err != nil {
		t.Fatalf("seed log: %v", err)
	}
	_, evs, err := p.core.store.GetEventsForSession(context.Background(), sid, common.ReadOptions{After: -1})
	if err != nil {
		t.Fatalf("read log: %v", err)
	}
	interruptID := evs[1].ID

	ctx := users.ContextWithActor(context.Background(), actor)
	if err := p.AnswerInterrupt(ctx, sid, arcID, interruptID, "yes", false); err != nil {
		t.Fatalf("AnswerInterrupt: %v", err)
	}
	waitForArc(t, p.History, sid, arcID, func(a *history.Arc) bool {
		return a.Status() == history.ArcStatusDone &&
			len(a.Interrupts) == 1 && a.Interrupts[0].Status == history.InterruptAnswered
	})
}

// stubTasks adapts a stubTaskSource to the []*agent.Task a spec takes.
func stubTasks(src *stubTaskSource) agent.TaskSet {
	var out []*agent.Task
	for _, m := range src.All() {
		m := m
		out = append(out, &agent.Task{
			Metadata: m,
			Invoke: func(ctx context.Context, ref common.TaskRef, args any) (*common.TaskLaunch, error) {
				return src.Start(ctx, m.Name, ref, args)
			},
			Controller: src,
		})
	}
	return agent.NewTaskSet(out)
}

// stubTaskSource is the one task source a test spec names: it holds the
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
	fakeLLM
	calls atomic.Int32
}

func (l *countingLLM) Response(ctx context.Context, t *history.ModelTranscript, opts *agent.LLMOptions) (*agent.LLMResponse, error) {
	l.calls.Add(1)
	return l.fakeLLM.Response(ctx, t, opts)
}

func (l *countingLLM) StreamResponse(ctx context.Context, t *history.ModelTranscript, opts *agent.LLMOptions, tokens common.Sink[agent.Token]) (*agent.LLMResponse, error) {
	l.calls.Add(1)
	return l.fakeLLM.StreamResponse(ctx, t, opts, tokens)
}

// The task ingress is built inside the agent over its own queue: a report a
// task files lands in the log and the arc it opens is worked by the pool, not
// by whoever reported.
func TestPooledWiresTaskReportsToItsQueue(t *testing.T) {
	llm := &countingLLM{fakeLLM: fakeLLM{reply: &agent.LLMResponse{ModelID: "fake", Content: "the audit found 3 things"}}}
	registry := common.NewTaskRegistry()
	if err := registry.RegisterTask(common.TaskMetadata{Name: "audit", Description: "audit the cluster"}); err != nil {
		t.Fatalf("RegisterTask: %v", err)
	}
	spec := testSpec()
	spec.Tasks = stubTasks(&stubTaskSource{meta: registry})
	p := newTestPooled(t, llm, spec, 0)

	// Seed a session whose arc invoked the task and answered without waiting.
	sid, arc := "s1", "arc-1"
	actor := users.Actor{UserID: "alice", TenantID: "acme"}
	if _, err := p.core.persistor.Persist(context.Background(),
		&events.Event{SessionID: sid, AgentID: PooledAgentID, Typ: events.UserMessageEventType, CorrelationID: &arc, Actor: actor,
			Payload: events.UserMessagePayload{Content: events.TextContent("audit the cluster"), Actor: actor}},
		&events.Event{SessionID: sid, AgentID: PooledAgentID, ID: "msg-1", Typ: events.AssistantMessageEventType, CorrelationID: &arc,
			Payload: events.AssistantMessagePayload{ModelID: "fake", Content: "starting the audit"}},
		&events.Event{SessionID: sid, AgentID: PooledAgentID, ID: "task-1", Typ: events.AsyncTaskInvokeEventType, CorrelationID: &arc,
			Actor: actor, Payload: events.AsyncTaskInvokePayload{TaskName: "audit", Actor: actor}},
	); err != nil {
		t.Fatalf("seed log: %v", err)
	}

	report := ingress.TaskReport{
		Kind:    ingress.TaskReportCompleted,
		Outcome: events.AsyncTaskOutcomeSuccess,
		Result:  "3 findings",
	}
	if err := p.Report(context.Background(), common.TaskRef{SessionID: sid, ID: "task-1"}, report); err != nil {
		t.Fatalf("Report: %v", err)
	}

	// A spec that names no tasks has nowhere to report to.
	noTasks := newTestPooled(t, llm, testSpec(), 0)
	if err := noTasks.Report(context.Background(), common.TaskRef{SessionID: sid, ID: "task-1"}, report); err == nil {
		t.Error("Report on a spec without tasks was accepted")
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
// afterwards, and a second Stop is a no-op. A worker count below one is
// refused at construction.
func TestPooledStopShutsThePoolDown(t *testing.T) {
	llm := &fakeLLM{reply: &agent.LLMResponse{ModelID: "fake", Content: "done"}}
	if _, err := NewPooledAgent(context.Background(), inmeminfra.NewMemStore(), testSpec(), agent.FixedLLMResolver(llm), inmeminfra.NewMemMediaStoreProvider(), 0); err == nil {
		t.Error("zero workers accepted")
	}
	p, err := NewPooledAgent(context.Background(), inmeminfra.NewMemStore(), testSpec(), agent.FixedLLMResolver(llm), inmeminfra.NewMemMediaStoreProvider(), 2)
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

// Capabilities returns what the fake was built with; the fake declares no
// capabilities of its own.
func (fake *blockingLLM) Capabilities() agent.Capabilities { return agent.Capabilities{} }

// Capabilities returns what the fake was built with; the fake declares no
// capabilities of its own.
func (fake *countingLLM) Capabilities() agent.Capabilities { return agent.Capabilities{} }

// Capabilities returns what the fake was built with; the fake declares no
// capabilities of its own.
func (fake *fakeLLM) Capabilities() agent.Capabilities { return agent.Capabilities{} }
