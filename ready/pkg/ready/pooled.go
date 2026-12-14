package ready

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
	"fillbrunn.ai/kube-agent/inmeminfra/pkg/inmeminfra"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/proto/pkg/ingress"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// PooledAgent is a ready-to-use single agent in one process whose runs happen
// on a pool of workers: one ArcWorker and one CompactionWorker, served by
// worker goroutines consuming an in-memory work queue — the in-process shape
// of a deployed tier. Unlike SynchronousAgent, work does not happen in the
// caller's goroutine: Ask persists the message, enqueues the arc and returns,
// and the pool works the arc off the queue.
//
// The queue, the leases and the cancels are the in-memory implementations and
// are held inside the agent: the workers and the task ingress talk over them
// without either side being exposed. What leaves the agent is the reports
// ingress (Reports), which a task runner attaches to.
//
// One PooledAgent serves as many sessions as it is asked; the session is a
// parameter of Ask, AskAndWait, History, Cancel and AnswerInterrupt, never
// held by the PooledAgent. The constructor starts the pool; Stop shuts it
// down and waits for the in-flight items to finish, so an agent that is never
// stopped leaks its workers.
type PooledAgent struct {
	core    *core
	queue   *inmeminfra.MemWorkQueue
	reports *ingress.TaskReports
	settles *settleHub

	poolCtx     context.Context
	stopPool    context.CancelFunc
	wg          sync.WaitGroup
	mu          sync.Mutex
	consumeErrs []error
	stopped     bool
}

// NewPooledAgent builds the agent the spec describes and wires it into a
// ready-to-use pooled agent over the store given: a pool of workers consumers
// serving one ArcWorker and one CompactionWorker off an in-memory work queue.
// The model is a ModelResolver: every run resolves its client per session,
// with the session media store minted from the provider given. Everything is
// stamped with PooledAgentID. Compaction is served when the spec names a
// compaction method. A nil store, a spec naming no model, a nil model
// resolver, a nil media provider or a worker count below one is refused.
func NewPooledAgent(ctx context.Context, store Store, spec Spec, models agent.ModelResolver, media common.MediaStoreProvider, workers int, opts ...Option) (*PooledAgent, error) {
	if workers <= 0 {
		return nil, fmt.Errorf("a pooled agent needs at least one worker, got %d", workers)
	}
	c, err := newCore(ctx, store, spec, PooledAgentID, models, media, opts...)
	if err != nil {
		return nil, err
	}
	p := &PooledAgent{
		core:    c,
		queue:   inmeminfra.NewMemWorkQueue(),
		settles: newSettleHub(),
	}
	p.queue.OnSettled = p.settles.settle

	// The task ingress is built here rather than handed in: the queue it
	// enqueues onto is the pool's own, and a caller wires a task runner by
	// attaching to Reports, not by reaching the queue.
	if spec.Tasks != nil && len(spec.Tasks.All()) > 0 {
		reportsOpts := []ingress.ReportsOption{}
		if c.logger != nil {
			reportsOpts = append(reportsOpts, ingress.WithReportsLogger(c.logger))
		}
		reports, err := ingress.NewTaskReports(c.persistor, c.store, taskSetView{spec.Tasks, spec.TaskController}, p.queue, reportsOpts...)
		if err != nil {
			return nil, fmt.Errorf("the task reports do not build: %w", err)
		}
		p.reports = reports
	}

	arcWorker, err := c.arcWorker(agent.NewEnqueueStarter(p.queue), c.resolver, c.arcLease)
	if err != nil {
		return nil, err
	}
	compactor, err := c.compactionWorker(p.queue)
	if err != nil {
		return nil, err
	}

	// The pool: every consumer serves both workers off the same queue, so a
	// person's turn, a task's report and a due compaction contend for the
	// same workers, in arrival order.
	p.poolCtx, p.stopPool = context.WithCancel(context.Background())
	for i := 0; i < workers; i++ {
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			if err := p.queue.Consume(p.poolCtx, arcWorker, compactor); err != nil {
				p.mu.Lock()
				p.consumeErrs = append(p.consumeErrs, err)
				p.mu.Unlock()
			}
		}()
	}
	return p, nil
}

// open persists the message that opens a new arc and returns the arc's ID
// with the stored opening event, whose seq is the enqueue's trigger.
func (p *PooledAgent) open(ctx context.Context, sessionID, message string, actor users.Actor) (string, *events.Event, error) {
	arcID := common.NewEventID()
	opening := &events.Event{
		SessionID:     sessionID,
		AgentID:       p.core.agentID,
		Typ:           events.UserMessageEventType,
		CorrelationID: &arcID,
		Actor:         actor,
		Payload:       events.UserMessagePayload{Content: events.TextContent(message), Actor: actor},
	}
	stored, err := p.core.persistor.Persist(ctx, opening)
	if err != nil {
		return "", nil, err
	}
	return arcID, stored[0], nil
}

// Ask opens a new arc in the session with what the user said and enqueues it:
// the pool works the arc, and Ask returns as soon as the item is queued, with
// the arc's ID. The message is already in the log when Ask returns or fails,
// so a failed enqueue leaves a logged message that no run was served —
// enqueue it again with the returned arc's ref. Completion is learned from
// History or the event sink, or waited for with AskAndWait.
func (p *PooledAgent) Ask(ctx context.Context, sessionID, message string, actor users.Actor) (string, error) {
	arcID, stored, err := p.open(ctx, sessionID, message, actor)
	if err != nil {
		return "", err
	}
	ref := common.ArcRef{SessionID: sessionID, ArcID: arcID}
	if err := p.queue.Enqueue(ctx, ref, p.core.agentID, stored.Seq); err != nil {
		return "", err
	}
	return arcID, nil
}

// AskAndWait is Ask plus a wait for the arc's work item to settle: it returns
// the session's history as the run left it, the way SynchronousAgent.Ask
// does, except the run happened on the pool. A settle with an error is
// returned as the error; the log still holds whatever the run recorded.
func (p *PooledAgent) AskAndWait(ctx context.Context, sessionID, message string, actor users.Actor) (*history.History, error) {
	arcID, stored, err := p.open(ctx, sessionID, message, actor)
	if err != nil {
		return nil, err
	}
	ref := common.ArcRef{SessionID: sessionID, ArcID: arcID}
	// The waiter is registered before the enqueue, so an item worked the
	// instant it lands cannot settle before anybody is listening.
	settled, cancel := p.settles.wait(ref)
	if err := p.queue.Enqueue(ctx, ref, p.core.agentID, stored.Seq); err != nil {
		cancel()
		return nil, err
	}
	select {
	case err := <-settled:
		if err != nil {
			return nil, err
		}
	case <-ctx.Done():
		cancel()
		return nil, ctx.Err()
	}
	return p.History(ctx, sessionID)
}

// AnswerInterrupt answers a pending interrupt on an arc and enqueues the arc,
// so the pool resumes it. The response is in the log before the enqueue.
func (p *PooledAgent) AnswerInterrupt(ctx context.Context, sessionID, arcID, interruptID string, response any, isRejected bool) error {
	ref := common.ArcRef{SessionID: sessionID, ArcID: arcID}
	stored, err := p.core.persistor.Persist(ctx, &events.Event{
		SessionID:     sessionID,
		AgentID:       p.core.agentID,
		Typ:           events.InterruptResponseEventType,
		CorrelationID: &arcID,
		Actor:         users.ActorFrom(ctx),
		Payload: events.InterruptResponsePayload{
			CausationID: interruptID,
			Response:    response,
			IsRejected:  isRejected,
			Actor:       users.ActorFrom(ctx),
		},
	})
	if err != nil {
		return err
	}
	return p.queue.Enqueue(ctx, ref, p.core.agentID, stored[0].Seq)
}

// Cancel withdraws an arc: the record goes down first, since it is the only
// durable part, the fast-path notification second, and the arc is enqueued
// so a run in flight stops at its next step that can see either and a settled
// arc is worked once more to record what became of it.
func (p *PooledAgent) Cancel(ctx context.Context, sessionID, arcID, reason string) error {
	ref := common.ArcRef{SessionID: sessionID, ArcID: arcID}
	stored, err := p.core.persistor.Persist(ctx, &events.Event{
		SessionID:     sessionID,
		AgentID:       p.core.agentID,
		Typ:           events.CancelEventType,
		CorrelationID: &arcID,
		Actor:         users.ActorFrom(ctx),
		Payload:       events.CancelPayload{Reason: &reason},
	})
	if err != nil {
		return err
	}
	if err := p.core.cancels.NotifyCancel(ctx, ref); err != nil {
		return err
	}
	return p.queue.Enqueue(ctx, ref, p.core.agentID, stored[0].Seq)
}

// History folds the session's whole log as it stands.
func (p *PooledAgent) History(ctx context.Context, sessionID string) (*history.History, error) {
	snap, evs, err := p.core.store.GetEventsForSession(ctx, sessionID, common.ReadOptions{After: -1})
	if err != nil {
		return nil, err
	}
	return common.FoldEvents(snap, evs)
}

// Report files a task's report into the session's log and enqueues the arc it
// opens onto the pool's own queue, worked under PooledAgentID — the task
// ingress is built inside the agent over the pool's persistor and queue, and
// this is its only way in. A spec that names no tasks has nowhere to report.
func (p *PooledAgent) Report(ctx context.Context, ref common.TaskRef, report ingress.TaskReport) error {
	if p.reports == nil {
		return errors.New("the spec names no tasks, so there is nowhere to report to")
	}
	return p.reports.Report(ctx, ref, p.core.agentID, report)
}

// Stop shuts the pool down: it cancels the consumers' context and waits for
// them to return, which for the in-memory queue means waiting for the
// in-flight items to finish. It returns the consumers' errors, if any. Stop
// is idempotent.
func (p *PooledAgent) Stop() error {
	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return errors.Join(p.consumeErrs...)
	}
	p.stopped = true
	p.mu.Unlock()
	p.stopPool()
	p.wg.Wait()
	p.mu.Lock()
	defer p.mu.Unlock()
	return errors.Join(p.consumeErrs...)
}

// settleHub fans the queue's settled items out to the AskAndWait callers
// waiting on them. One item settles once, when it is finally worked or has
// failed; lease-held retries do not settle.
type settleHub struct {
	mu      sync.Mutex
	waiters map[common.ArcRef][]chan error
}

func newSettleHub() *settleHub {
	return &settleHub{waiters: map[common.ArcRef][]chan error{}}
}

// wait registers a waiter for the arc's next settle and returns its channel
// — buffered, so a settle never blocks on a waiter that has given up — and a
// cancel that deregisters it.
func (h *settleHub) wait(ref common.ArcRef) (<-chan error, func()) {
	ch := make(chan error, 1)
	h.mu.Lock()
	h.waiters[ref] = append(h.waiters[ref], ch)
	h.mu.Unlock()
	return ch, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		waiters := h.waiters[ref]
		for i, w := range waiters {
			if w == ch {
				h.waiters[ref] = append(waiters[:i], waiters[i+1:]...)
				break
			}
		}
		if len(h.waiters[ref]) == 0 {
			delete(h.waiters, ref)
		}
	}
}

// settle delivers the item's outcome to every waiter on its arc.
func (h *settleHub) settle(item common.WorkItem, err error) {
	ref := common.ArcRef{SessionID: item.SessionID, ArcID: item.ArcID}
	h.mu.Lock()
	waiters := h.waiters[ref]
	delete(h.waiters, ref)
	h.mu.Unlock()
	for _, ch := range waiters {
		ch <- err
	}
}
