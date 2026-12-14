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

// ArcWorker runs the agent over an arc that already exists, under the lease
// that keeps two runs off it. Every way into an arc shares one worker, because
// the lease only excludes callers that acquire the same one.
//
// It holds nothing belonging to one session. The session arrives with the arc,
// so one worker serves a whole tier.
type ArcWorker struct {
	persistor common.EventPersistor
	source    common.EventSource
	resolver  AgentResolver
	lease     ArcLease

	// tokens follows a reply as it is written, and is nil for a worker nobody
	// is watching, which is every worker with no interface attached.
	tokens common.TokenSink

	// cancels stops a run that is already inside a tool or a stream, and is
	// nil for a worker that only stops between steps.
	cancels CancelWatcher

	// compactions starts the compaction a due round reports, outside the run,
	// and is nil for a worker that leaves the request standing in the log.
	compactions CompactionStarter

	// cache is the worker's cache of built agents, keyed by the id the work
	// item named, with the revision each was built from — a changed
	// definition rebuilds, an unchanged one is reused.
	cache *Cache

	// tasks is the process's task controller, the way persistor is the
	// process's log: both are bound to the work item's session when the item
	// arrives, and handed to the run. Nil for a worker that runs no tasks.
	tasks common.TaskController

	// media mints the session-scoped media store each work item's run gets:
	// Store is called with the bare session ID as the namespace, and the
	// framework imposes no key structure beyond that. Required, because a
	// run needs a store to resolve the media a transcript may carry.
	media common.MediaStoreProvider

	// models resolves the model each work item's run asks, per run: the
	// credential for the arc's actor, the session media store built in.
	// Required, same rule as the media provider.
	models ModelResolver

	// secrets resolves the model credential for the arc's actor — carried on
	// the work item's context — under the model ref as the opaque key. Nil
	// resolves an empty credential, for processes whose models need none.
	secrets common.SecretStore

	// modes is how much of the log the worker's runs disclose in their
	// projections.
	modes history.Modes

	// snapshots is when the worker reads through a stored fold snapshot and
	// saves one. The zero value reads the whole log and never saves.
	snapshots SnapshotPolicy

	// logger receives the worker's lifecycle records. Set with WithLogger;
	// nil becomes slog.Default() at build.
	logger *slog.Logger
}

// ArcWorkerOption configures parts of a worker that not every worker has.
type ArcWorkerOption func(*ArcWorker)

// WithLogger gives a worker the logger its work items report to, and the
// logger its resolved agents inherit: a run of an agent built without
// WithLogging logs to the worker's logger, carried on the run's context.
// Nil means slog.Default().
func WithLogger(logger *slog.Logger) ArcWorkerOption {
	return func(w *ArcWorker) { w.logger = logger }
}

// WithTokenSink gives a worker somewhere to stream replies as they arrive.
// The agent only knows the common.TokenSink interface; to stream across
// processes, wrap a broker: agent.WithTokenSink(common.BrokerTokenSink(broker)),
// with the broker implementation (Redis, in-memory, ...) chosen by the host.
func WithTokenSink(tokens common.TokenSink) ArcWorkerOption {
	return func(w *ArcWorker) { w.tokens = tokens }
}

// WithTaskController gives the worker the process's task controller. Each
// work item's run gets it bound to the item's session (common.InSession) as
// RunOptions.Controller, the way the persistor is bound — the agent only
// offers the tasks' metadata.
func WithTaskController(tasks common.TaskController) ArcWorkerOption {
	return func(w *ArcWorker) { w.tasks = tasks }
}

// WithCancelWatcher lets a cancel reach work the run has already started.
// Without one a run stops at its next guarded write, which is the tool or the
// task after the one it is in.
func WithCancelWatcher(cancels CancelWatcher) ArcWorkerOption {
	return func(w *ArcWorker) { w.cancels = cancels }
}

// CompactionStarter starts the compaction a COMPACTION_REQUESTED asks for,
// outside the run that wrote it: a queue deployment enqueues the work item
// for the compaction worker to be served off it, a queue-less one runs the
// worker on a goroutine. It must return promptly — the run is waiting on the
// notification, not on the compaction.
type CompactionStarter interface {
	StartCompaction(ctx context.Context, sessionID, requestID, agentID string)
}

// WithCompactionStarter gives a worker the starter a run's compaction
// notification reaches, when a round finds compaction due.
func WithCompactionStarter(starter CompactionStarter) ArcWorkerOption {
	return func(w *ArcWorker) { w.compactions = starter }
}

// EnqueueStarter adapts a queue's CompactionEnqueuer to CompactionStarter: the
// compaction is enqueued and the error discarded, since the starter's contract
// has no way to report it — the COMPACTION_REQUESTED event in the log is the
// durable record, and the next run of the session re-detects the due
// compaction. A queue itself does not implement CompactionStarter; wrap it
// with this where a worker needs a starter over it. The queue-less
// deployments serve the starter inline instead (see inmeminfra's
// DirectWorkQueue).
type EnqueueStarter struct {
	Enqueuer common.CompactionEnqueuer
}

var _ CompactionStarter = (*EnqueueStarter)(nil)

// NewEnqueueStarter wraps a queue's CompactionEnqueuer so the queue can serve
// as a worker's compaction starter.
func NewEnqueueStarter(enqueuer common.CompactionEnqueuer) *EnqueueStarter {
	return &EnqueueStarter{Enqueuer: enqueuer}
}

// StartCompaction enqueues the compaction and returns as soon as the item is
// queued, never after the compaction ran.
func (s *EnqueueStarter) StartCompaction(ctx context.Context, sessionID, requestID, agentID string) {
	_ = s.Enqueuer.EnqueueCompaction(ctx, sessionID, requestID, agentID)
}

// WithModes sets how much of the log the worker's runs disclose in their
// projections. Without one, DefaultModes.
func WithModes(modes history.Modes) ArcWorkerOption {
	return func(w *ArcWorker) { w.modes = modes }
}

// WithSnapshotPolicy sets when the worker reads the log through a stored fold
// snapshot and saves one at the end of a work item. Without one, snapshots
// are neither read nor saved.
func WithSnapshotPolicy(policy SnapshotPolicy) ArcWorkerOption {
	return func(w *ArcWorker) { w.snapshots = policy }
}

// NewArcWorker builds a worker from the parts a run is made of. The lease is
// required, because it is where the caller states its serialization: a
// one-shot process that calls Work one at a time takes inmeminfra.NoopLease, an
// in-process queue takes inmeminfra.MemArcLease, a multi-process tier takes a
// real one (redisinfra.NewRedisLease). A nil lease is refused rather than
// defaulted, since a wrong default runs an arc twice. The media provider is
// required for the same reason: every run needs a session media store, and a
// worker without a provider cannot mint one. Where the same backend serves
// other concerns too, the provider passed here is already decorated
// (common.PrefixMediaStoreProvider); the framework adds no prefix of its own.
func NewArcWorker(persistor common.EventPersistor, source common.EventSource, resolver AgentResolver, lease ArcLease, media common.MediaStoreProvider, models ModelResolver, secrets common.SecretStore, options ...ArcWorkerOption) (*ArcWorker, error) {
	if persistor == nil || source == nil || resolver == nil || lease == nil || media == nil || models == nil {
		return nil, errors.New("an arc worker needs a persistor, a source, a resolver, a lease, a media store provider and a model resolver")
	}
	worker := &ArcWorker{persistor: persistor, source: source, resolver: resolver, lease: lease, media: media, models: models, secrets: secrets, modes: history.DefaultModes(), cache: newCache()}
	for _, option := range options {
		option(worker)
	}
	worker.logger = resolveLogger(worker.logger).With("component", "arc-worker")
	return worker, nil
}

// Work replays an arc from the log and runs the agent over it. It returns
// false without running when another caller holds the arc, which leaves that
// arc owed a run.
//
// The work item names the agent that works the arc, and there is no default:
// a caller that cannot name one has nothing to hand the worker. The agent is
// resolved once the arc is held, so a resolver that cannot build it fails a
// worker that owns the arc rather than one queued behind somebody else.
//
// triggerSeq is the seq of the event that caused the work item, carried on
// the item by its producer; zero when no single event did. When set, the
// continuation hook for exactly that event fires before the run.
func (w *ArcWorker) Work(ctx context.Context, ref common.ArcRef, agentID string, triggerSeq int) (bool, error) {
	if agentID == "" {
		return false, errors.New("a work item names no agent")
	}
	// The worker's logger rides on the context, so the agent it resolves and
	// the run it starts inherit it where the agent was built without one, and
	// so the run's hooks and tools reach it with LoggerFrom.
	ctx = withLogger(ctx, w.logger)
	log := w.logger.With("session", ref.SessionID, "arc", ref.ArcID, "agent", agentID)
	release, ok, err := w.lease.Acquire(ctx, ref)
	if err != nil {
		log.ErrorContext(ctx, "could not take the arc lease", "error", err)
		return false, fmt.Errorf("could not take the lease on arc %s: %w", ref, err)
	}
	if !ok {
		log.DebugContext(ctx, "arc lease held by another run, leaving the item")
		return false, nil
	}
	defer release()
	log.InfoContext(ctx, "working arc", "trigger_seq", triggerSeq)

	ctx, stop := w.watchForCancel(ctx, ref)
	defer stop()

	h, snapInfo, folded, err := w.arcHistory(ctx, ref)
	if err != nil {
		log.ErrorContext(ctx, "could not read the arc's history", "error", err)
		return false, err
	}
	// The arc's actor enters the context here, before the agent is resolved:
	// the agent's build (MCP/A2A auth) and the run's tools and hooks reach it
	// with users.ActorFrom, and the credential below resolves for it. The
	// worker derives it from the arc in the log, because a queued item's
	// context carries no actor of its own.
	ctx = users.ContextWithActor(ctx, arcActor(h, ref.ArcID))
	spec, err := w.resolver.ResolveAgent(ctx, agentID)
	if err != nil {
		log.ErrorContext(ctx, "could not resolve the agent", "error", err)
		return false, fmt.Errorf("resolve agent %s for arc %s: %w", agentID, ref, err)
	}
	loop, err := w.cache.loopFor(agentID, spec)
	if err != nil {
		log.ErrorContext(ctx, "could not build the agent", "error", err)
		return false, fmt.Errorf("build agent %s for arc %s: %w", agentID, ref, err)
	}
	// The event that caused this item fires its continuation hook — from
	// the batch when this read carried it, from the fold when a snapshot
	// already covered it. A trigger a snapshot swallowed without its fold
	// carrying it gets one full read. The hooks fired are the spec's — the
	// same ones the agent below was built with — so the worker never reads
	// them off the loop.
	if triggerSeq > 0 && !fireTriggerHook(ctx, spec.Hooks, h, folded, triggerSeq) {
		h, snapInfo, folded, err = w.arcHistoryWith(ctx, ref, common.ReadOptions{After: -1})
		if err != nil {
			return false, err
		}
		fireTriggerHook(ctx, spec.Hooks, h, folded, triggerSeq)
	}
	// The session the work item names is stamped onto everything the run
	// writes and every task ref it hands out, here where the session is
	// known: the run itself never sees it. The run's media store is minted
	// the same way, scoped to the bare session ID as the namespace — the
	// framework adds no prefix of its own.
	sessionMedia, err := w.media.Store(ref.SessionID)
	if err != nil {
		return false, fmt.Errorf("mint the session media store for %s: %w", ref.SessionID, err)
	}
	// The model is resolved for this run, through the worker's model
	// resolver: the credential for the arc's actor — on the context — under
	// the model ref as the opaque key, the session media store built in.
	modelRef := spec.Config.Model.Ref
	var credential string
	if w.secrets != nil {
		credential, err = w.secrets.Get(ctx, modelRef)
		if err != nil {
			return false, fmt.Errorf("resolve the credential for %s as %s: %w", modelRef, users.ActorFrom(ctx).String(), err)
		}
	}
	runLLM, err := w.models.ResolveModel(ctx, modelRef, credential, sessionMedia, spec.Config.Model.Capabilities)
	if err != nil {
		return false, fmt.Errorf("resolve the model for arc %s: %w", ref, err)
	}
	runOpts := RunOptions{
		Persistor:    common.AsSession(ref.SessionID, common.AsAgent(agentID, w.persistor)),
		History:      h,
		ArcID:        ref.ArcID,
		Modes:        w.modes,
		Tokens:       w.tokenSink(ref),
		SessionMedia: sessionMedia,
		LLM:          runLLM,
		OnCompactionDue: func(notifyCtx context.Context, requestID string) {
			w.notifyCompactionDue(notifyCtx, ref.SessionID, requestID, agentID)
		},
	}
	if w.tasks != nil {
		runOpts.Controller = common.InSession(ref.SessionID, w.tasks)
	}
	runErr := loop.Run(ctx, runOpts)
	log.DebugContext(ctx, "work item done", "error", runErr)
	// The save point of a work item: once the run is over, never inside it.
	// The run folded into h as it went, so h is at the log's head now. A save
	// that fails or is not due costs the next read a full replay, nothing
	// more, so it does not touch the run's result.
	saveSnapshot(ctx, log, w.persistor, ref.SessionID, h, snapInfo, w.snapshots)
	return true, runErr
}

// NewLoop builds the agent the spec describes. It lives here, on the worker
// side of the package, because the mapping from spec fields to constructor
// options is the worker's business: the spec is data and carries no options.
func (s AgentSpec) NewLoop() (*AgentLoop, error) {
	return NewAgentLoop(s.Config, loopOptions(s)...)
}

// loopOptions maps a spec's fields onto the loop constructor's WithX options,
// in a fixed order. A nil field means "not set" and yields no option — except
// Hooks, whose zero value is "no hooks" and is applied unconditionally,
// where it changes nothing.
func loopOptions(spec AgentSpec) []AgentOption {
	var opts []AgentOption
	if spec.Logger != nil {
		opts = append(opts, WithLogging(spec.Logger))
	}
	if spec.TaskController != nil {
		opts = append(opts, WithAgentTaskController(spec.TaskController))
	}
	if spec.Tools != nil {
		opts = append(opts, WithTools(spec.Tools))
	}
	if spec.Skills != nil && len(spec.Skills.All()) > 0 {
		opts = append(opts, WithSkills(spec.Skills))
	}
	if spec.Tasks != nil && len(spec.Tasks.All()) > 0 {
		opts = append(opts, WithTasks(spec.Tasks))
	}
	if len(spec.Interrupts) > 0 {
		opts = append(opts, WithInterrupts(spec.Interrupts))
	}
	opts = append(opts, WithHooks(spec.Hooks))
	return opts
}

// fireTriggerHook fires the continuation hook for the one event a work item
// names as its trigger: from the folded batch when the read carried the
// event, otherwise from the fold itself. It reports whether the trigger was
// found at all, so the caller can fall back to a full read when a snapshot
// covered the event without its fold carrying it.
//
// The hooks come in as a parameter — the spec's, the same ones the agent was
// built with — so the loop needs no worker-facing trigger API. Whether the
// event was already processed is the caller's business — the worker keeps the
// trigger seq it last fired for — this function only fires.
func fireTriggerHook(ctx context.Context, hooks Hooks, h *history.History, evs []*events.Event, seq int) bool {
	if hooks.AfterTaskResult == nil && hooks.AfterTaskEvent == nil && hooks.AfterInterruptResponse == nil {
		return true
	}
	for _, ev := range evs {
		if ev.Seq == seq {
			fireExternalEvent(ctx, hooks, h, ev)
			return true
		}
	}
	return fireTriggerFromFold(ctx, hooks, h, seq)
}

// fireExternalEvent fires the continuation hook for one folded event: a task
// result or notification, or an interrupt response.
func fireExternalEvent(ctx context.Context, hooks Hooks, h *history.History, ev *events.Event) {
	switch ev.Typ {
	case events.AsyncTaskResultEventType:
		if hooks.AfterTaskResult == nil {
			return
		}
		pl, ok := ev.Payload.(events.AsyncTaskResultPayload)
		if !ok {
			return
		}
		view := TaskResultView{
			TaskID:  pl.CausationID,
			Outcome: taskStatusOfOutcome(pl.Outcome),
			Result:  pl.Result,
			Seq:     ev.Seq,
		}
		if task, ok := h.Tasks[pl.CausationID]; ok {
			view.TaskName = task.TaskName
		}
		hooks.AfterTaskResult(ctx, view)
	case events.AsyncTaskEventEventType, events.AsyncTaskInputRequestedEventType, events.AsyncTaskInputProvidedEventType:
		if hooks.AfterTaskEvent == nil {
			return
		}
		if view, ok := taskEventView(ev); ok {
			hooks.AfterTaskEvent(ctx, view)
		}
	case events.InterruptResponseEventType:
		if hooks.AfterInterruptResponse == nil {
			return
		}
		pl, ok := ev.Payload.(events.InterruptResponsePayload)
		if !ok {
			return
		}
		calls := interruptCallIDs(h)
		view := InterruptResponseView{
			InterruptID: pl.CausationID,
			Response:    pl.Response,
			IsRejected:  pl.IsRejected,
			Actor:       pl.Actor,
			CallID:      calls[pl.CausationID],
			Seq:         ev.Seq,
		}
		if ev.CorrelationID != nil {
			view.ArcID = *ev.CorrelationID
		}
		hooks.AfterInterruptResponse(ctx, view)
	}
}

// fireTriggerFromFold resolves a trigger the fold already carries — one at
// or below a snapshot's seq — to its hook view and fires it. The fold keys
// every hooked event by seq: a settled task's FinishedSeq, a task transcript
// entry's Seq, an answered interrupt's ResolvedSeq. It reports whether any
// record matched the seq.
func fireTriggerFromFold(ctx context.Context, hooks Hooks, h *history.History, seq int) bool {
	for _, task := range h.Tasks {
		if hooks.AfterTaskResult != nil && task.FinishedSeq != nil && *task.FinishedSeq == seq {
			hooks.AfterTaskResult(ctx, TaskResultView{
				TaskID:   task.ID,
				TaskName: task.TaskName,
				Outcome:  task.Status,
				Result:   task.Result,
				Seq:      seq,
			})
			return true
		}
		if hooks.AfterTaskEvent != nil {
			for _, te := range task.Events {
				if te.Seq == seq {
					hooks.AfterTaskEvent(ctx, TaskEventView{
						TaskID:     task.ID,
						Type:       string(te.Type),
						Class:      te.Class,
						Payload:    te.Payload,
						Visibility: string(te.Visibility),
						Seq:        te.Seq,
					})
					return true
				}
			}
		}
	}
	if hooks.AfterInterruptResponse != nil {
		for _, arc := range h.Arcs {
			interrupts := append([]*history.Interrupt{}, arc.Interrupts...)
			for _, resp := range arc.Responses {
				for _, call := range resp.ToolCalls {
					if call.Interrupt != nil {
						interrupts = append(interrupts, call.Interrupt)
					}
				}
			}
			for _, in := range interrupts {
				if in.ResolvedSeq == nil || *in.ResolvedSeq != seq {
					continue
				}
				view := InterruptResponseView{
					InterruptID: in.ID,
					ArcID:       in.CorrelationID,
					CallID:      in.CausationID,
					Response:    in.Response,
					IsRejected:  in.Status == history.InterruptRejected,
					Seq:         seq,
				}
				if in.Responder != nil {
					view.Actor = *in.Responder
				}
				hooks.AfterInterruptResponse(ctx, view)
				return true
			}
		}
	}
	return false
}

// interruptCallIDs maps each interrupt in the folded history to the call it
// holds, empty for arc-wide ones.
func interruptCallIDs(h *history.History) map[string]string {
	calls := map[string]string{}
	for _, arc := range h.Arcs {
		for _, in := range arc.Interrupts {
			calls[in.ID] = in.CausationID
		}
		for _, resp := range arc.Responses {
			for _, call := range resp.ToolCalls {
				if call.Interrupt != nil {
					calls[call.Interrupt.ID] = call.Interrupt.CausationID
				}
			}
		}
	}
	return calls
}

// taskStatusOfOutcome maps a result's outcome onto the task status vocabulary
// the views use.
func taskStatusOfOutcome(o events.AsyncTaskOutcome) events.TaskStatus {
	switch o {
	case events.AsyncTaskOutcomeSuccess:
		return events.TaskStatusSuccess
	case events.AsyncTaskOutcomeFailed:
		return events.TaskStatusFailed
	case events.AsyncTaskOutcomeCancelled:
		return events.TaskStatusCancelled
	}
	return ""
}

// taskEventView maps one persisted task event to its view.
func taskEventView(ev *events.Event) (TaskEventView, bool) {
	view := TaskEventView{Seq: ev.Seq}
	switch pl := ev.Payload.(type) {
	case events.AsyncTaskEventPayload:
		view.Type = string(history.AsyncTaskEventNotification)
		view.TaskID = pl.CausationID
		view.Class = pl.Class
		view.Payload = pl.Payload
		view.Visibility = string(pl.LLMVisibility)
	case events.AsyncTaskInputRequestedPayload:
		view.Type = string(history.AsyncTaskEventInputRequested)
		view.TaskID = pl.CausationID
		view.Payload = pl.Message
		view.Visibility = string(pl.LLMVisibility)
	case events.AsyncTaskInputProvidedPayload:
		view.Type = string(history.AsyncTaskEventInputProvided)
		view.TaskID = pl.CausationID
		view.Payload = pl.Message
	default:
		return TaskEventView{}, false
	}
	return view, true
}
// arcActor returns the actor that opened the arc, for per-actor resolution:
// the credential and the media store of a run belong to whoever asked. A
// task-opened arc carries the task event's actor; an arc with none resolves
// as the empty actor, which a store reads as the shared credential.
func arcActor(h *history.History, arcID string) users.Actor {
	for _, arc := range h.Arcs {
		if arc.ID == arcID && arc.Actor != nil {
			return *arc.Actor
		}
	}
	return users.Actor{}
}

// sessionActor returns the actor of the session's first arc, for a compaction
// item, which names a session rather than an arc.
func sessionActor(h *history.History) users.Actor {
	if len(h.Arcs) > 0 && h.Arcs[0].Actor != nil {
		return *h.Arcs[0].Actor
	}
	return users.Actor{}
}

// notifyCompactionDue hands a run's compaction notification to the starter.
// The context is detached from the run's, because a run that suspends right
// after writing the request is over by the time the compaction should start,
// and the compaction must not end with it. A nil starter leaves the request
// standing in the log for anyone to take.
func (w *ArcWorker) notifyCompactionDue(ctx context.Context, sessionID, requestID, agentID string) {
	if w.compactions == nil {
		return
	}
	w.compactions.StartCompaction(context.WithoutCancel(ctx), sessionID, requestID, agentID)
}

// watchForCancel derives the context the run is stopped through, and a stop to
// call when the run is over.
//
// It subscribes before the caller replays the arc. A cancel written before
// this point is in what the replay reads, and one written after it is
// delivered here, so nothing falls between the two. A watcher that misses it
// anyway only costs latency, because the guard still refuses the run's next
// guarded write.
func (w *ArcWorker) watchForCancel(ctx context.Context, ref common.ArcRef) (context.Context, func()) {
	if w.cancels == nil {
		return ctx, func() {}
	}

	cancelled, unwatch := w.cancels.Watch(ctx, ref)
	ctx, abort := context.WithCancel(ctx)
	go func() {
		select {
		case <-cancelled:
			abort()
		case <-ctx.Done():
		}
	}()
	return ctx, func() {
		// The context is cancelled first, so the goroutine is on its way out
		// before the subscription it was watching goes away.
		abort()
		unwatch()
	}
}

// tokenSink labels what the agent streams with the arc it is streaming for.
// The agent knows the message, the worker knows the arc, and neither knows
// where the text ends up.
//
// It is nil for a worker nobody is watching, which is what stops the agent
// paying for a sink that discards.
func (w *ArcWorker) tokenSink(ref common.ArcRef) common.Sink[Token] {
	if w.tokens == nil {
		return nil
	}
	sink := w.tokens
	return common.SinkFromFunc(func(ctx context.Context, toks ...Token) {
		for _, tok := range toks {
			sink.Consume(ctx, common.StreamToken{
				SessionID: ref.SessionID,
				ArcID:     ref.ArcID,
				MessageID: tok.MessageID,
				Content:   tok.Content,
				Seq:       tok.Seq,
				End:       tok.End,
			})
		}
	})
}

// arcHistory loads and folds the events one arc is run from. Under the
// worker's snapshot policy the read returns the session's latest snapshot,
// when there is one, plus the events above it, and the fold resumes from the
// snapshot; what is returned alongside is only the snapshot's info, so the
// save point at the end of the work item can tell how stale it is — the
// snapshot's fold itself stays here, in the read.
func (w *ArcWorker) arcHistory(ctx context.Context, ref common.ArcRef) (*history.History, *common.SnapshotInfo, []*events.Event, error) {
	return w.arcHistoryWith(ctx, ref, w.snapshots.readOptions())
}

// arcHistoryWith is the read under the options given: the worker's snapshot
// policy by default, no snapshots for the one full read a swallowed trigger
// gets.
func (w *ArcWorker) arcHistoryWith(ctx context.Context, ref common.ArcRef, opts common.ReadOptions) (*history.History, *common.SnapshotInfo, []*events.Event, error) {
	// The store partitions by session, so what comes back is this session's;
	// the fold names no session and does not check.
	snap, stored, err := w.source.GetEventsForArc(ctx, ref, opts)
	if err != nil {
		return nil, nil, nil, err
	}
	h, err := common.FoldEvents(snap, stored)
	if err != nil {
		return nil, nil, nil, err
	}
	return h, snap.Info(), stored, nil
}
