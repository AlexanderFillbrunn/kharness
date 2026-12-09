package agent

import (
	"context"
	"errors"
	"fillbrunn.ai/kube-agent/inmeminfra/pkg/inmeminfra"
	"fmt"
	"log/slog"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// Store is the log a Local runs on: write, read, and the cancel checks the
// write guard makes. inmeminfra.MemStore and common.FileStore satisfy it as they
// stand; a service's store (pginfra, redisinfra) satisfies it the same way.
type Store interface {
	common.EventPersistor
	common.EventSource
	common.CancelSource
}

// LocalAgentID is the one agent ID a Local's work items and events name: a
// Local is single-agent by design, so the ID is static.
const LocalAgentID = "local"

// Sources are the process-held parts a definition names: tool, skill and task
// sources by name. Nil maps mean the definition names nothing from them. The
// model needs no source: the provider is given to NewSynchronousAgent directly.
type Sources struct {
	Tools  map[string]ToolProvider
	Skills map[string]SkillSource
	Tasks  map[string]TaskSource
}

// localCompactionResolver equips the Local's compaction worker per session:
// the compaction's model is resolved with the actor on the context and the
// session's media store, the way a run's model is.
type localCompactionResolver struct {
	def common.AgentDefinition
	llm LLM
}

// ResolveCompaction returns the compaction for the context's actor and the
// session's media store, with the Local's one model.
func (r localCompactionResolver) ResolveCompaction(ctx context.Context, _ string, sessionMedia common.MediaStore) (*Compaction, error) {
	return compactionPlan(ctx, r.def, fixedLLMResolver{llm: r.llm}, nil, nil, sessionMedia)
}

// localResolver answers every agent id with the one agent a Local built.
type localResolver struct {
	agent *AgentLoop
}

// ResolveAgent returns the agent, whatever the id.
func (r localResolver) ResolveAgent(context.Context, string) (*AgentLoop, error) {
	return r.agent, nil
}

// SynchronousAgent is a ready-to-use single agent in one process: the agent built from
// the definition given, an ArcWorker over a store the caller plugs in, and a
// direct work queue that runs every item in the caller's own goroutine.
// Nothing runs in the background, so there is no Start or Stop to call and no
// goroutine of the SynchronousAgent's own; Ask runs one round synchronously, and
// whatever arrives out of band — a task's report, a due compaction — is
// worked where it was made.
//
// One SynchronousAgent serves as many sessions as it is asked; the session is a
// parameter of Ask, History, Cancel and AnswerInterrupt, never held by the
// SynchronousAgent.
type SynchronousAgent struct {
	store     Store
	persistor common.EventPersistor
	worker    *ArcWorker
	queue     *inmeminfra.DirectWorkQueue
	cancels   *inmeminfra.MemCancels
	agentID   string

	logger *slog.Logger
	modes  history.Modes
	tokens common.TokenSink
	tasks  common.TaskController
	media  common.MediaStoreProvider
}

// LocalOption configures parts of a Local that not every one has.
type LocalOption func(*SynchronousAgent)

// WithLocalLogger gives the Local's worker the logger its items report to.
func WithLocalLogger(logger *slog.Logger) LocalOption {
	return func(l *SynchronousAgent) { l.logger = logger }
}

// WithLocalModes sets how much of the log the Local's runs disclose in their
// projections. Without one, history.DefaultModes().
func WithLocalModes(modes history.Modes) LocalOption {
	return func(l *SynchronousAgent) { l.modes = modes }
}

// WithLocalTokenSink gives the Local somewhere to stream replies as they
// arrive, the way ArcWorker's WithTokenSink does.
func WithLocalTokenSink(sink common.TokenSink) LocalOption {
	return func(l *SynchronousAgent) { l.tokens = sink }
}

// WithLocalTaskController gives the Local the process's task controller, the
// way ArcWorker's WithTaskController does.
func WithLocalTaskController(tasks common.TaskController) LocalOption {
	return func(l *SynchronousAgent) { l.tasks = tasks }
}

// NewSynchronousAgent builds the agent the definition describes and wires it into a
// ready-to-use local agent over the store given. The definition is the one
// agent this Local runs and the model is its one model — a plain LLM, no
// resolvers, as easy to construct as possible; the worker wraps it in a
// fixed model resolver. The ID everything is stamped with is LocalAgentID.
// The media provider is the Local's worker's: every run mints its
// session-scoped media store from it, so it is required like the worker's.
// Compaction is served when the definition names a compaction method. A nil
// store, an empty definition name, a nil model or a nil media provider is
// refused.
func NewSynchronousAgent(ctx context.Context, store Store, def common.AgentDefinition, model LLM, sources Sources, media common.MediaStoreProvider, opts ...LocalOption) (*SynchronousAgent, error) {
	if store == nil || def.Name == "" {
		return nil, errors.New("a local agent needs a store and a named definition")
	}
	if model == nil {
		return nil, errors.New("a local agent needs a model")
	}
	if media == nil {
		return nil, errors.New("a local agent needs a media store provider")
	}
	l := &SynchronousAgent{
		store:   store,
		queue:   inmeminfra.NewDirectWorkQueue(),
		cancels: inmeminfra.NewMemCancels(),
		agentID: LocalAgentID,
		media:   media,
	}
	for _, opt := range opts {
		opt(l)
	}
	ag, err := buildAgent(ctx, def, sources.Tools, sources.Skills, sources.Tasks, nil, nil, nil)
	if err != nil {
		return nil, fmt.Errorf("the definition does not build: %w", err)
	}
	resolver := localResolver{agent: ag}
	models := FixedLLMResolver(model)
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
	worker, err := NewArcWorker(l.persistor, store, resolver, inmeminfra.NewMemArcLease(), l.media, models, nil, workerOpts...)
	if err != nil {
		return nil, err
	}
	l.worker = worker

	var compactor *CompactionWorker
	if def.Compaction.Method != "" {
		modes := l.modes
		if modes == (history.Modes{}) {
			modes = history.DefaultModes()
		}
		compactor, err = NewCompactionWorker(l.persistor, store, localCompactionResolver{def: def, llm: model}, inmeminfra.NewMemSessionLease(), l.queue, modes, l.media)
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
func (l *SynchronousAgent) Ask(ctx context.Context, sessionID, message string, actor users.Actor) (*history.History, error) {
	arcID := common.NewEventID()
	opening := &events.Event{
		SessionID:     sessionID,
		AgentID:       l.agentID,
		Typ:           events.UserMessageEventType,
		CorrelationID: &arcID,
		Actor:         actor,
		Payload:       events.UserMessagePayload{Content: events.TextContent(message), Actor: actor},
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
func (l *SynchronousAgent) AnswerInterrupt(ctx context.Context, sessionID, arcID, interruptID string, response any, isRejected bool) (*history.History, error) {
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
func (l *SynchronousAgent) History(ctx context.Context, sessionID string) (*history.History, error) {
	snap, evs, err := l.store.GetEventsForSession(ctx, sessionID, common.ReadOptions{})
	if err != nil {
		return nil, err
	}
	return common.FoldEvents(snap, evs)
}

// Cancel withdraws an arc: the record goes down first, since it is the only
// durable part, and the fast-path notification second. The arc a running Ask
// is working stops at its next step that can see either.
func (l *SynchronousAgent) Cancel(ctx context.Context, sessionID, arcID, reason string) error {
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
