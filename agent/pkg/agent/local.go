package agent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// Store is the log a Local runs on: write, read, and the cancel checks the
// write guard makes. common.MemStore and common.FileStore satisfy it as they
// stand; a service's store (pginfra, redisinfra) satisfies it the same way.
type Store interface {
	common.EventPersistor
	common.EventSource
	common.CancelSource
}

// Local is a ready-to-use agent in one process: an ArcWorker over a store the
// caller plugs in, with a direct work queue that runs every item in the
// caller's own goroutine. Nothing runs in the background, so there is no
// Start or Stop to call and no goroutine of the Local's own; Ask runs one
// round synchronously, and whatever arrives out of band — a task's report, a
// due compaction — is worked where it was made.
//
// One Local serves as many sessions as it is asked; the session is a
// parameter of Ask, History and Cancel, never held by the Local.
type Local struct {
	store     Store
	persistor common.EventPersistor
	worker    *ArcWorker
	queue     *common.DirectWorkQueue
	cancels   *common.MemCancels
	agentID   string

	logger     *slog.Logger
	modes      history.Modes
	tokens     common.TokenSink
	tasks      common.TaskController
	compaction CompactionResolver
}

// LocalOption configures parts of a Local that not every one has.
type LocalOption func(*Local)

// WithLocalLogger gives the Local's worker the logger its items report to.
func WithLocalLogger(logger *slog.Logger) LocalOption {
	return func(l *Local) { l.logger = logger }
}

// WithLocalModes sets how much of the log the Local's runs disclose in their
// projections. Without one, history.DefaultModes().
func WithLocalModes(modes history.Modes) LocalOption {
	return func(l *Local) { l.modes = modes }
}

// WithLocalTokenSink gives the Local somewhere to stream replies as they
// arrive, the way ArcWorker's WithTokenSink does.
func WithLocalTokenSink(sink common.TokenSink) LocalOption {
	return func(l *Local) { l.tokens = sink }
}

// WithLocalTaskController gives the Local the process's task controller, the
// way ArcWorker's WithTaskController does.
func WithLocalTaskController(tasks common.TaskController) LocalOption {
	return func(l *Local) { l.tasks = tasks }
}

// WithLocalCompactionResolver equips the Local with a compaction worker served
// off the same queue. Without one, a due compaction request stands in the log
// for nobody — runs still record it, nothing serves it.
func WithLocalCompactionResolver(resolver CompactionResolver) LocalOption {
	return func(l *Local) { l.compaction = resolver }
}

// NewLocal builds a ready-to-use agent over the store given. The resolver
// answers which agent works an arc; agentID is the one work items and events
// name. A nil store or resolver, or an empty agentID, is refused.
func NewLocal(store Store, resolver AgentResolver, agentID string, opts ...LocalOption) (*Local, error) {
	if store == nil || resolver == nil || agentID == "" {
		return nil, errors.New("a local agent needs a store, a resolver and an agent ID")
	}
	l := &Local{
		store:   store,
		queue:   common.NewDirectWorkQueue(),
		cancels: common.NewMemCancels(),
		agentID: agentID,
	}
	for _, opt := range opts {
		opt(l)
	}
	// The write path every producer shares: cancels guarded, IDs and
	// timestamps minted. Session and agent are stamped by the worker per run.
	l.persistor = common.MintIdentity(common.GuardCancellation(store, store))

	workerOpts := []ArcWorkerOption{
		WithCancelWatcher(l.cancels),
		WithCompactionStarter(l.queue),
	}
	if l.logger != nil {
		workerOpts = append(workerOpts, WithLogger(l.logger))
	}
	if l.modes != (history.Modes{}) {
		workerOpts = append(workerOpts, WithModes(l.modes))
	}
	if l.tokens != nil {
		workerOpts = append(workerOpts, WithTokenSink(l.tokens))
	}
	if l.tasks != nil {
		workerOpts = append(workerOpts, WithTaskController(l.tasks))
	}
	worker, err := NewArcWorker(l.persistor, store, resolver, common.NewMemArcLease(), workerOpts...)
	if err != nil {
		return nil, err
	}
	l.worker = worker

	var compactor *CompactionWorker
	if l.compaction != nil {
		modes := l.modes
		if modes == (history.Modes{}) {
			modes = history.DefaultModes()
		}
		compactor, err = NewCompactionWorker(l.persistor, store, l.compaction, common.NewMemSessionLease(), l.queue, modes)
		if err != nil {
			return nil, err
		}
	}

	// The queue is direct, so there is nothing to serve: items enqueued while
	// a run is in flight are worked inline where they were made.
	l.queue.SetRunners(worker, compactor)
	return l, nil
}

// Ask runs one round synchronously: it opens a new arc in the session with
// what the user said, works the arc to its end, and returns the session's
// history as the run left it. Call it again for the next round.
func (l *Local) Ask(ctx context.Context, sessionID, message string, actor users.Actor) (*history.History, error) {
	arcID := common.NewEventID()
	opening := &events.Event{
		SessionID:     sessionID,
		AgentID:       l.agentID,
		Typ:           events.UserMessageEventType,
		CorrelationID: &arcID,
		Actor:         actor,
		Payload:       events.UserMessagePayload{Content: message, Actor: actor},
	}
	stored, err := l.persistor.Persist(ctx, opening)
	if err != nil {
		return nil, err
	}
	ref := common.ArcRef{SessionID: sessionID, ArcID: arcID}
	worked, err := l.worker.Work(ctx, ref, l.agentID, stored[0].Seq)
	if err != nil {
		return nil, err
	}
	if !worked {
		// The message above opened this arc, so nothing can be holding it.
		return nil, fmt.Errorf("arc %s is already being worked", arcID)
	}
	return l.History(ctx, sessionID)
}

// AnswerInterrupt answers a pending interrupt on an arc and runs the arc
// synchronously, so the returned history shows the answer folded in and the
// arc resumed. response is what the human answered; isRejected refuses a
// call-scoped interrupt instead. The actor is taken from the context.
func (l *Local) AnswerInterrupt(ctx context.Context, sessionID, arcID, interruptID string, response any, isRejected bool) (*history.History, error) {
	ref := common.ArcRef{SessionID: sessionID, ArcID: arcID}
	stored, err := l.persistor.Persist(ctx, &events.Event{
		SessionID:     sessionID,
		AgentID:       l.agentID,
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
		return nil, err
	}
	worked, err := l.worker.Work(ctx, ref, l.agentID, stored[0].Seq)
	if err != nil {
		return nil, err
	}
	if !worked {
		return nil, fmt.Errorf("arc %s is already being worked", arcID)
	}
	return l.History(ctx, sessionID)
}

// History folds the session's whole log as it stands.
func (l *Local) History(ctx context.Context, sessionID string) (*history.History, error) {
	snap, evs, err := l.store.GetEventsForSession(ctx, sessionID, common.ReadOptions{})
	if err != nil {
		return nil, err
	}
	return common.FoldEvents(snap, evs)
}

// Cancel withdraws an arc: the record goes down first, since it is the only
// durable part, and the fast-path notification second. The arc a running Ask
// is working stops at its next step that can see either.
func (l *Local) Cancel(ctx context.Context, sessionID, arcID, reason string) error {
	ref := common.ArcRef{SessionID: sessionID, ArcID: arcID}
	ev := &events.Event{
		SessionID:     sessionID,
		AgentID:       l.agentID,
		Typ:           events.CancelEventType,
		CorrelationID: &arcID,
		Actor:         users.ActorFrom(ctx),
		Payload:       events.CancelPayload{Reason: &reason},
	}
	if _, err := l.persistor.Persist(ctx, ev); err != nil {
		return err
	}
	return l.cancels.NotifyCancel(ctx, ref)
}
