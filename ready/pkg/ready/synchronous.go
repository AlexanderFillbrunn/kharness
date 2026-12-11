package ready

import (
	"context"
	"fmt"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
	"fillbrunn.ai/kube-agent/inmeminfra/pkg/inmeminfra"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// SynchronousAgent is a ready-to-use single agent in one process: the agent
// built from the spec, an ArcWorker over the store the caller plugs in, and a
// direct work queue that runs every item in the caller's own goroutine.
// Nothing runs in the background, so there is no Start or Stop to call and no
// goroutine of the SynchronousAgent's own; Ask runs one round synchronously,
// and whatever arrives out of band — a task's report, a due compaction — is
// worked where it was made.
//
// One SynchronousAgent serves as many sessions as it is asked; the session is
// a parameter of Ask, History, Cancel and AnswerInterrupt, never held by the
// SynchronousAgent.
type SynchronousAgent struct {
	core   *core
	worker *agent.ArcWorker
	queue  *inmeminfra.DirectWorkQueue
}

// NewSynchronousAgent builds the agent the spec describes and wires it into a
// ready-to-use synchronous agent over the store given. The model is a
// ModelResolver: every run resolves its client per session, with the session
// media store minted from the provider given. Everything is stamped with
// SynchronousAgentID. Compaction is served when the spec names a compaction
// method. A nil store, a spec naming no model, a nil model resolver or a nil
// media provider is refused.
func NewSynchronousAgent(ctx context.Context, store Store, spec Spec, models agent.ModelResolver, media common.MediaStoreProvider, opts ...Option) (*SynchronousAgent, error) {
	c, err := newCore(ctx, store, spec, SynchronousAgentID, models, media, opts...)
	if err != nil {
		return nil, err
	}
	s := &SynchronousAgent{core: c, queue: inmeminfra.NewDirectWorkQueue()}
	worker, err := c.arcWorker(s.queue, c.resolver, c.arcLease)
	if err != nil {
		return nil, err
	}
	s.worker = worker
	compactor, err := c.compactionWorker(s.queue)
	if err != nil {
		return nil, err
	}
	// The queue is direct, so there is nothing to serve: items enqueued while
	// a run is in flight are worked inline where they were made.
	s.queue.SetRunners(worker, compactor)
	return s, nil
}

// Ask runs one round synchronously: it opens a new arc in the session with
// what the user said, works the arc to its end, and returns the session's
// history as the run left it. Call it again for the next round.
func (s *SynchronousAgent) Ask(ctx context.Context, sessionID, message string, actor users.Actor) (*history.History, error) {
	arcID := common.NewEventID()
	opening := &events.Event{
		SessionID:     sessionID,
		AgentID:       s.core.agentID,
		Typ:           events.UserMessageEventType,
		CorrelationID: &arcID,
		Actor:         actor,
		Payload:       events.UserMessagePayload{Content: events.TextContent(message), Actor: actor},
	}
	stored, err := s.core.persistor.Persist(ctx, opening)
	if err != nil {
		return nil, err
	}
	ref := common.ArcRef{SessionID: sessionID, ArcID: arcID}
	worked, err := s.worker.Work(ctx, ref, s.core.agentID, stored[0].Seq)
	if err != nil {
		return nil, err
	}
	if !worked {
		// The message above opened this arc, so nothing can be holding it.
		return nil, fmt.Errorf("arc %s is already being worked", arcID)
	}
	return s.History(ctx, sessionID)
}

// AnswerInterrupt answers a pending interrupt on an arc and runs the arc
// synchronously, so the returned history shows the answer folded in and the
// arc resumed. response is what the human answered; isRejected refuses a
// call-scoped interrupt instead. The actor is taken from the context.
func (s *SynchronousAgent) AnswerInterrupt(ctx context.Context, sessionID, arcID, interruptID string, response any, isRejected bool) (*history.History, error) {
	ref := common.ArcRef{SessionID: sessionID, ArcID: arcID}
	stored, err := s.core.persistor.Persist(ctx, &events.Event{
		SessionID:     sessionID,
		AgentID:       s.core.agentID,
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
	worked, err := s.worker.Work(ctx, ref, s.core.agentID, stored[0].Seq)
	if err != nil {
		return nil, err
	}
	if !worked {
		return nil, fmt.Errorf("arc %s is already being worked", arcID)
	}
	return s.History(ctx, sessionID)
}

// History folds the session's whole log as it stands.
func (s *SynchronousAgent) History(ctx context.Context, sessionID string) (*history.History, error) {
	snap, evs, err := s.core.store.GetEventsForSession(ctx, sessionID, common.ReadOptions{After: -1})
	if err != nil {
		return nil, err
	}
	return common.FoldEvents(snap, evs)
}

// Cancel withdraws an arc: the record goes down first, since it is the only
// durable part, and the fast-path notification second. The arc a running Ask
// is working stops at its next step that can see either.
func (s *SynchronousAgent) Cancel(ctx context.Context, sessionID, arcID, reason string) error {
	ref := common.ArcRef{SessionID: sessionID, ArcID: arcID}
	ev := &events.Event{
		SessionID:     sessionID,
		AgentID:       s.core.agentID,
		Typ:           events.CancelEventType,
		CorrelationID: &arcID,
		Actor:         users.ActorFrom(ctx),
		Payload:       events.CancelPayload{Reason: &reason},
	}
	if _, err := s.core.persistor.Persist(ctx, ev); err != nil {
		return err
	}
	return s.core.cancels.NotifyCancel(ctx, ref)
}
