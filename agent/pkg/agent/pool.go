package agent

import (
	"context"
	"errors"
	"fillbrunn.ai/kube-agent/inmeminfra/pkg/inmeminfra"
	"fmt"
	"log/slog"
	"sync"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/proto/pkg/ingress"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// PooledAgentID is the one agent ID a PooledAgent's work items and events
// name: like a Local, a PooledAgent is single-agent by design, so the ID is
// static.
const PooledAgentID = "pooled"

// DefaultPoolWorkers is how many queue consumers a PooledAgent starts when
// WithPoolWorkers says nothing.
const DefaultPoolWorkers = 4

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
// ingress (Reports), which a task runner attaches to, the way devchat's does.
//
// One PooledAgent serves as many sessions as it is asked; the session is a
// parameter of Ask, AskAndWait, History, Cancel and AnswerInterrupt, never
// held by the PooledAgent. The constructor starts the pool; Stop shuts it
// down and waits for the in-flight items to finish, so an agent that is never
// stopped leaks its workers.
type PooledAgent struct {
	store     Store
	persistor common.EventPersistor
	queue     *inmeminfra.MemWorkQueue
	cancels   *inmeminfra.MemCancels
	agentID   string

	// reports is the task ingress built over the agent's own persistor and
	// queue, when the definition names task sources. Nil otherwise.
	reports *ingress.TaskReports

	// settles fans the queue's settled items out to AskAndWait callers.
	settles *settleHub

	poolCtx     context.Context
	stopPool    context.CancelFunc
	wg          sync.WaitGroup
	mu          sync.Mutex
	consumeErrs []error
	stopped     bool
}

// poolConfig collects what the PoolOptions set. None of it is held on the
// PooledAgent once the constructor has run — unlike SynchronousAgent, no
// method of a PooledAgent reads the worker's logger, modes, sinks or media
// back, so they stay constructor locals rather than fields.
type poolConfig struct {
	logger    *slog.Logger
	modes     history.Modes
	tokens    common.TokenSink
	events    common.EventSink
	tasks     common.TaskController
	agentOpts []AgentOption
	snapshot  SnapshotPolicy
	workers   int
}

// PoolOption configures parts of a PooledAgent that not every one has.
type PoolOption func(*poolConfig)

// WithPoolLogger gives the pool's workers the logger their items report to.
func WithPoolLogger(logger *slog.Logger) PoolOption {
	return func(c *poolConfig) { c.logger = logger }
}

// WithPoolModes sets how much of the log the pool's runs disclose in their
// projections. Without one, history.DefaultModes().
func WithPoolModes(modes history.Modes) PoolOption {
	return func(c *poolConfig) { c.modes = modes }
}

// WithPoolTokenSink gives the pool's arc worker somewhere to stream replies
// as they arrive, the way ArcWorker's WithTokenSink does.
func WithPoolTokenSink(sink common.TokenSink) PoolOption {
	return func(c *poolConfig) { c.tokens = sink }
}

// WithPoolEventSink gives the pool's persistor a sink every written batch is
// published to, the way common.PublishEvents does. Without one, nothing is
// published.
func WithPoolEventSink(sink common.EventSink) PoolOption {
	return func(c *poolConfig) { c.events = sink }
}

// WithPoolTaskController gives the pool's arc worker the process's task
// controller, the way ArcWorker's WithTaskController does. Without one, the
// task source the definition names serves as the controller, since a
// selected TaskSource is one.
func WithPoolTaskController(tasks common.TaskController) PoolOption {
	return func(c *poolConfig) { c.tasks = tasks }
}

// WithPoolHooks gives the agent the hooks its runs fire, the way WithHooks
// does.
func WithPoolHooks(hooks Hooks) PoolOption {
	return func(c *poolConfig) { c.agentOpts = append(c.agentOpts, WithHooks(hooks)) }
}

// WithPoolSnapshotPolicy sets when the pool's workers read the log through a
// stored fold snapshot and save one. Without one, snapshots are neither read
// nor saved.
func WithPoolSnapshotPolicy(policy SnapshotPolicy) PoolOption {
	return func(c *poolConfig) { c.snapshot = policy }
}

// WithPoolWorkers sets how many consumers serve the queue. Without one,
// DefaultPoolWorkers. Zero or less is refused.
func WithPoolWorkers(n int) PoolOption {
	return func(c *poolConfig) { c.workers = n }
}

// NewPooledAgent builds the agent the definition describes and wires it into a
// ready-to-use pooled agent over the store given: a pool of consumers serving
// one ArcWorker and one CompactionWorker off an in-memory work queue. The
// definition is the one agent this PooledAgent runs and the model is its one
// model — a plain LLM, no resolvers, as easy to construct as possible. The ID
// everything is stamped with is PooledAgentID. The media provider is required
// like the worker's. Compaction is served when the definition names a
// compaction method. A nil store, an empty definition name, a nil model or a
// nil media provider is refused.
func NewPooledAgent(ctx context.Context, store Store, def common.AgentDefinition, model LLM, sources Sources, media common.MediaStoreProvider, opts ...PoolOption) (*PooledAgent, error) {
	if store == nil || def.Name == "" {
		return nil, errors.New("a pooled agent needs a store and a named definition")
	}
	if model == nil {
		return nil, errors.New("a pooled agent needs a model")
	}
	if media == nil {
		return nil, errors.New("a pooled agent needs a media store provider")
	}
	cfg := poolConfig{workers: DefaultPoolWorkers}
	for _, opt := range opts {
		opt(&cfg)
	}
	if cfg.workers <= 0 {
		return nil, fmt.Errorf("a pooled agent needs at least one worker, got %d", cfg.workers)
	}

	p := &PooledAgent{
		store:   store,
		queue:   inmeminfra.NewMemWorkQueue(),
		cancels: inmeminfra.NewMemCancels(),
		agentID: PooledAgentID,
		settles: newSettleHub(),
	}
	// The write path every producer shares: cancels guarded, IDs and
	// timestamps minted, published to the sink where one is given. The arc
	// worker and the task ingress both write through it.
	p.persistor = common.PublishEvents(
		common.MintIdentity(common.GuardCancellation(store, store)),
		cfg.events,
	)
	p.queue.OnSettled = p.settles.settle

	ag, err := buildAgent(ctx, def, sources.Tools, sources.Skills, sources.Tasks, nil, nil, nil, cfg.agentOpts...)
	if err != nil {
		return nil, fmt.Errorf("the definition does not build: %w", err)
	}

	// The task ingress is built here rather than handed in: the queue it
	// enqueues onto is the pool's own, and a caller wires a task runner by
	// attaching to Reports, not by reaching the queue.
	controller := cfg.tasks
	if len(def.Tasks) > 0 {
		taskSource, err := SelectTasks(def.Tasks, sources.Tasks)
		if err != nil {
			return nil, fmt.Errorf("the definition does not select its tasks: %w", err)
		}
		reportsOpts := []ingress.ReportsOption{}
		if cfg.logger != nil {
			reportsOpts = append(reportsOpts, ingress.WithReportsLogger(cfg.logger))
		}
		reports, err := ingress.NewTaskReports(p.persistor, store, taskSource, p.queue, reportsOpts...)
		if err != nil {
			return nil, fmt.Errorf("the task reports do not build: %w", err)
		}
		p.reports = reports
		if controller == nil {
			controller = taskSource
		}
	}

	workerOpts := []ArcWorkerOption{
		WithCancelWatcher(p.cancels),
		WithCompactionStarter(p.queue),
	}
	if cfg.logger != nil {
		workerOpts = append(workerOpts, WithLogger(cfg.logger))
	}
	if cfg.modes != (history.Modes{}) {
		workerOpts = append(workerOpts, WithModes(cfg.modes))
	}
	if cfg.tokens != nil {
		workerOpts = append(workerOpts, WithTokenSink(cfg.tokens))
	}
	if controller != nil {
		workerOpts = append(workerOpts, WithTaskController(controller))
	}
	if cfg.snapshot.Enabled {
		workerOpts = append(workerOpts, WithSnapshotPolicy(cfg.snapshot))
	}
	// One worker for the whole pool: it holds nothing belonging to one
	// session, and the per-arc lease keeps two runs off one arc.
	arcWorker, err := NewArcWorker(p.persistor, store, localResolver{agent: ag}, inmeminfra.NewMemArcLease(), media, FixedLLMResolver(model), nil, workerOpts...)
	if err != nil {
		return nil, err
	}

	modes := cfg.modes
	if modes == (history.Modes{}) {
		modes = history.DefaultModes()
	}
	var compactor *CompactionWorker
	if def.Compaction.Method != "" {
		compactorOpts := []CompactionWorkerOption{}
		if cfg.logger != nil {
			compactorOpts = append(compactorOpts, WithCompactionLogger(cfg.logger))
		}
		if cfg.snapshot.Enabled {
			compactorOpts = append(compactorOpts, WithCompactionSnapshotPolicy(cfg.snapshot))
		}
		compactor, err = NewCompactionWorker(p.persistor, store, localCompactionResolver{def: def, llm: model}, inmeminfra.NewMemSessionLease(), p.queue, modes, media, compactorOpts...)
		if err != nil {
			return nil, err
		}
	}

	// The pool: every consumer serves both workers off the same queue, so a
	// person's turn, a task's report and a due compaction contend for the
	// same workers, in arrival order.
	p.poolCtx, p.stopPool = context.WithCancel(context.Background())
	for i := 0; i < cfg.workers; i++ {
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
		AgentID:       p.agentID,
		Typ:           events.UserMessageEventType,
		CorrelationID: &arcID,
		Actor:         actor,
		Payload:       events.UserMessagePayload{Content: events.TextContent(message), Actor: actor},
	}
	stored, err := p.persistor.Persist(ctx, opening)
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
	if err := p.queue.Enqueue(ctx, ref, p.agentID, stored.Seq); err != nil {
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
	if err := p.queue.Enqueue(ctx, ref, p.agentID, stored.Seq); err != nil {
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
	stored, err := p.persistor.Persist(ctx, &events.Event{
		SessionID:     sessionID,
		AgentID:       p.agentID,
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
	return p.queue.Enqueue(ctx, ref, p.agentID, stored[0].Seq)
}

// Cancel withdraws an arc: the record goes down first, since it is the only
// durable part, the fast-path notification second, and the arc is enqueued
// so a run in flight stops at its next step that can see either and a settled
// arc is worked once more to record what became of it.
func (p *PooledAgent) Cancel(ctx context.Context, sessionID, arcID, reason string) error {
	ref := common.ArcRef{SessionID: sessionID, ArcID: arcID}
	stored, err := p.persistor.Persist(ctx, &events.Event{
		SessionID:     sessionID,
		AgentID:       p.agentID,
		Typ:           events.CancelEventType,
		CorrelationID: &arcID,
		Actor:         users.ActorFrom(ctx),
		Payload:       events.CancelPayload{Reason: &reason},
	})
	if err != nil {
		return err
	}
	if err := p.cancels.NotifyCancel(ctx, ref); err != nil {
		return err
	}
	return p.queue.Enqueue(ctx, ref, p.agentID, stored[0].Seq)
}

// History folds the session's whole log as it stands.
func (p *PooledAgent) History(ctx context.Context, sessionID string) (*history.History, error) {
	snap, evs, err := p.store.GetEventsForSession(ctx, sessionID, common.ReadOptions{})
	if err != nil {
		return nil, err
	}
	return common.FoldEvents(snap, evs)
}

// Reports returns the task ingress built over the pool's own persistor and
// queue, or nil when the definition names no task sources. A task runner
// attaches to it the way devchat's attaches to its ingress, naming the agent
// (PooledAgentID) the reports are worked under.
func (p *PooledAgent) Reports() *ingress.TaskReports {
	return p.reports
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
func (h *settleHub) wait(ref common.ArcRef) (chan error, func()) {
	ch := make(chan error, 1)
	h.mu.Lock()
	h.waiters[ref] = append(h.waiters[ref], ch)
	h.mu.Unlock()
	var once sync.Once
	cancel := func() {
		once.Do(func() {
			h.mu.Lock()
			defer h.mu.Unlock()
			ws := h.waiters[ref]
			for i, w := range ws {
				if w == ch {
					h.waiters[ref] = append(ws[:i], ws[i+1:]...)
					break
				}
			}
			if len(h.waiters[ref]) == 0 {
				delete(h.waiters, ref)
			}
		})
	}
	return ch, cancel
}

// settle is the queue's OnSettled: it releases every waiter on the item's arc.
// Compaction items name no arc and settle to nobody here.
func (h *settleHub) settle(item common.WorkItem, err error) {
	if item.IsCompaction() {
		return
	}
	ref := common.ArcRef{SessionID: item.SessionID, ArcID: item.ArcID}
	h.mu.Lock()
	ws := h.waiters[ref]
	delete(h.waiters, ref)
	h.mu.Unlock()
	for _, ch := range ws {
		ch <- err
	}
}
