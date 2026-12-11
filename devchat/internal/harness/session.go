package harness

import (
	"context"
	"errors"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fmt"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// session is one conversation against one log. It knows nothing about the
// screen: what it writes reaches the interface through the sink the persistor
// publishes to.
type session struct {
	// id names the session in the records it writes. The log's path serves,
	// since a session and its file are the same thing here.
	id    string
	store *common.FileStore
	// persistor is the store with the session's own writing rules around it:
	// what it files is filed under this session, and it refuses work on an arc
	// somebody has cancelled.
	persistor common.EventPersistor

	// worker runs the arc, under the lease that keeps two runs off it. A
	// person's turn acquires it like everything else that enters an arc.
	worker *agent.ArcWorker

	// cancels tells a run in progress that its arc was withdrawn, which is what
	// reaches a tool already running. It is nil for a session that only stops
	// runs between steps.
	cancels agent.CancelNotifier

	// controller reaches the tasks this harness runs, for the cancels a
	// command writes.
	controller common.TaskController

	// hooks are the answering-side hooks, consulted before an interrupt
	// response is written. The harness itself configures none; the field is
	// the seam a policy layer plugs into.
	hooks agent.Hooks

	// media mints the session-scoped media store a /attach writes into, with
	// the bare session ID as the namespace, the same scoping the worker
	// mints per run.
	media common.MediaStoreProvider

	actor users.Actor
}

// newArcID mints the identifier for an arc about to be opened. The caller
// names the arc up front, because cancelling needs the ID before the run has
// written anything.
func (s *session) newArcID() string { return common.NewEventID() }

// ref addresses one of this session's arcs. Everything that stores, locks or
// routes by arc is told the session too, since nothing outside this harness
// can assume there is only one.
func (s *session) ref(arcID string) common.ArcRef {
	return common.ArcRef{SessionID: s.id, ArcID: arcID}
}

// turn opens an arc with what the user said and runs the agent to the end of
// it.
func (s *session) turn(ctx context.Context, arcID, message string) error {
	return s.turnParts(ctx, arcID, events.TextContent(message))
}

// turnParts opens an arc with the given content parts — text plus any media
// refs a /attach stored — and runs the agent to the end of it.
func (s *session) turnParts(ctx context.Context, arcID string, parts []events.ContentPart) error {
	opening := &events.Event{
		SessionID:     s.id,
		AgentID:       localAgentID,
		Typ:           events.UserMessageEventType,
		CorrelationID: &arcID,
		Actor:         s.actor,
		Payload:       events.UserMessagePayload{Content: parts, Actor: s.actor},
	}
	stored, err := s.persistor.Persist(ctx, opening)
	if err != nil {
		return err
	}

	worked, err := s.worker.Work(ctx, s.ref(arcID), localAgentID, stored[0].Seq)
	if err != nil {
		return err
	}
	if !worked {
		// The message above opened this arc, so nothing can be holding it.
		// Something that does means the ID was not as new as it looked.
		return fmt.Errorf("arc %s is already being worked", arcID)
	}
	return nil
}

// cancel records that the user withdrew an arc. Writing it is the caller's
// job, since only they can name the actor.
//
// The record goes down first, because it is what the log and the next
// projection read and it is the only durable part. Telling the run is second
// and may fail: a run that hears nothing stops at its next guarded write
// anyway.
//
// The context here is not the run's, which is about to be cancelled.
func (s *session) cancel(ctx context.Context, arcID, reason string) error {
	payload := events.CancelPayload{}
	if reason != "" {
		payload.Reason = &reason
	}
	if _, err := s.persistor.Persist(ctx, &events.Event{
		SessionID:     s.id,
		AgentID:       localAgentID,
		Typ:           events.CancelEventType,
		CorrelationID: &arcID,
		Actor:         s.actor,
		Payload:       payload,
	}); err != nil {
		return err
	}
	if s.cancels == nil {
		return nil
	}
	return s.cancels.NotifyCancel(ctx, s.ref(arcID))
}

// cancelTask records that the user withdrew a task, and reaches the runner
// through the controller. The CANCEL event's correlation ID is the task ID,
// which is what settles the task in the log, with who cancelled it and when.
func (s *session) cancelTask(ctx context.Context, taskID, externalRef, reason string) error {
	payload := events.CancelPayload{TaskID: &taskID}
	if reason != "" {
		payload.Reason = &reason
	}
	if _, err := s.persistor.Persist(ctx, &events.Event{
		SessionID:     s.id,
		AgentID:       localAgentID,
		Typ:           events.CancelEventType,
		CorrelationID: &taskID,
		Actor:         s.actor,
		Payload:       payload,
	}); err != nil {
		return err
	}
	if s.controller == nil {
		return nil
	}
	return s.controller.Cancel(ctx, common.TaskAddress{SessionID: s.id, ExternalRef: externalRef}, reason)
}

// cancelArcTasks stops every unfinished task the arc started: a loop over the
// fold's task table, which is what cancelling an arc's tasks is. Each one gets
// its own task-addressed CANCEL and its own call to the controller.
func (s *session) cancelArcTasks(ctx context.Context, arcID, reason string) error {
	h, err := s.fullHistory(ctx)
	if err != nil {
		return err
	}
	var failures []error
	for _, task := range h.TasksOfArc(arcID) {
		if task.FinishedSeq != nil {
			continue
		}
		if err := s.cancelTask(ctx, task.ID, task.ExternalRef, reason); err != nil {
			failures = append(failures, fmt.Errorf("stop task %s: %w", task.ID, err))
		}
	}
	return errors.Join(failures...)
}

// interrupt raises an arc-wide interrupt on an open arc: the arc is held
// until a human answers with an INTERRUPT_RESPONSE naming the interrupt. The
// arc is checked against the log before the write, because a record the fold
// would refuse must not reach the log at all — a log holding one fails every
// later replay. It returns the interrupt's ID.
func (s *session) interrupt(ctx context.Context, arcID, reason string) (string, error) {
	h, err := s.arcHistory(ctx, arcID)
	if err != nil {
		return "", err
	}
	var arc *history.Arc
	for _, candidate := range h.Arcs {
		if candidate.ID == arcID {
			arc = candidate
			break
		}
	}
	if arc == nil {
		return "", fmt.Errorf("no arc %s in this session", arcID)
	}
	switch arc.Status() {
	case history.ArcStatusPending, history.ArcStatusInterrupted:
	default:
		return "", fmt.Errorf("arc %s is %s, so an interrupt on it would never be answered", arcID, arc.Status())
	}
	stored, err := s.persistor.Persist(ctx, &events.Event{
		SessionID:     s.id,
		AgentID:       localAgentID,
		Typ:           events.InterruptEventType,
		CorrelationID: &arcID,
		Actor:         s.actor,
		Payload:       events.InterruptPayload{Reason: reason},
	})
	if err != nil {
		return "", err
	}
	return stored[0].ID, nil
}

// answerInterrupt records the human's answer to an interrupt, naming it by
// ID. The response is whatever the answering side produced — text for a plain
// answer, structured for a form — and is never validated here. The caller
// owes the arc a run afterwards, since writing the response without handing
// the arc back to the worker could strand it. It returns the seq of the
// stored response event, to hand that run as its trigger.
func (s *session) answerInterrupt(ctx context.Context, arcID, interruptID string, response any) (int, error) {
	// The BeforeInterruptResponse hook decides the answer before it is
	// written: it may rewrite it, turn it into a rejection on a call-scoped
	// interrupt, or refuse the write.
	view := agent.InterruptResponseView{
		InterruptID: interruptID,
		ArcID:       arcID,
		Response:    response,
		Actor:       s.actor,
	}
	if h, err := s.arcHistory(ctx, arcID); err == nil {
		for _, arc := range h.Arcs {
			if arc.ID != arcID {
				continue
			}
			for _, in := range arc.Interrupts {
				if in.ID == interruptID {
					view.CallID = in.CausationID
				}
			}
			for _, resp := range arc.Responses {
				for _, call := range resp.ToolCalls {
					if call.Interrupt != nil && call.Interrupt.ID == interruptID {
						view.CallID = call.Interrupt.CausationID
					}
				}
			}
		}
	}
	decided, err := agent.DecideInterruptResponse(ctx, s.hooks, view)
	if err != nil {
		return 0, err
	}
	stored, err := s.persistor.Persist(ctx, &events.Event{
		SessionID:     s.id,
		AgentID:       localAgentID,
		Typ:           events.InterruptResponseEventType,
		CorrelationID: &arcID,
		Actor:         s.actor,
		Payload: events.InterruptResponsePayload{
			CausationID: interruptID,
			Response:    decided.Response,
			IsRejected:  decided.IsRejected,
			Actor:       s.actor,
		},
	})
	if err != nil {
		return 0, err
	}
	return stored[0].Seq, nil
}

// findInterrupt locates an interrupt by ID anywhere in the session — raised
// on an arc or on one of its calls — and returns the arc it belongs to.
func findInterrupt(h *history.History, id string) (string, *history.Interrupt) {
	for _, arc := range h.Arcs {
		for _, interrupt := range arc.Interrupts {
			if interrupt.ID == id {
				return arc.ID, interrupt
			}
		}
		for _, response := range arc.Responses {
			for _, call := range response.ToolCalls {
				if call.Interrupt != nil && call.Interrupt.ID == id {
					return arc.ID, call.Interrupt
				}
			}
		}
	}
	return "", nil
}

// arcHistory loads and folds the events one arc is run from, reading through
// the store's latest fold snapshot when there is one and resuming from it.
func (s *session) arcHistory(ctx context.Context, arcID string) (*history.History, error) {
	snap, stored, err := s.store.GetEventsForArc(ctx, s.ref(arcID), common.ReadOptions{UseSnapshots: true, After: -1})
	if err != nil {
		return nil, err
	}
	return common.FoldEvents(snap, stored)
}

// fullHistory folds the whole log, which is what the conversation already on
// disk is rendered from when the session opens.
func (s *session) fullHistory(ctx context.Context) (*history.History, error) {
	stored, err := s.store.Events(ctx)
	if err != nil {
		return nil, err
	}
	if len(stored) == 0 {
		return history.NewHistory(), nil
	}
	return history.Replay(stored)
}
