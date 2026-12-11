package api

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"

	apiproto "fillbrunn.ai/kube-agent/catalog/pkg/api"
	"fillbrunn.ai/kube-agent/catalog/pkg/catalog"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// This file is the logic behind the HTTP handlers: each function receives the
// stores and brokers it needs, does the work, and returns plain values or
// sentinel errors. The handlers in handlers.go only unwrap the request, call
// these, and wrap the result.

// ErrInterruptNotFound is returned when no pending interrupt matches.
var ErrInterruptNotFound = errors.New("no pending interrupt")

// ErrTaskNotFound is returned when the session's fold has no such task.
var ErrTaskNotFound = errors.New("no such task")

// ErrTaskNotWaiting is returned when the task is not waiting for input.
var ErrTaskNotWaiting = errors.New("task is not waiting for input")

// ErrRequestIDMismatch is returned when the request_id is not the pending
// question's event ID.
var ErrRequestIDMismatch = errors.New("request_id does not match the task's pending question")

// ErrBadAttachment is returned when an attachment fails the ingest check
// (mime allowlist, size cap); the handler maps it to a 400, since nothing was
// stored.
var ErrBadAttachment = errors.New("invalid attachment")

// fold loads a session's log into a History.
func fold(ctx context.Context, src common.EventSource, sessionID string) (*history.History, error) {
	snap, evs, err := src.GetEventsForSession(ctx, sessionID, common.ReadOptions{After: -1})
	if err != nil {
		return nil, err
	}
	return common.FoldEvents(snap, evs)
}

// openSession validates the agent and records a new session with a minted ID,
// gated by Authorize(session.create) and the Before/AfterSessionCreate hooks.
// A denial or hook error writes nothing. Nil modes opens the session with the
// default projection modes.
func openSession(ctx context.Context, agents catalog.AgentStore, sessions catalog.SessionStore, hooks catalog.Hooks, agent string, actor users.Actor, modes *history.Modes) (*catalog.Session, error) {
	if _, err := agents.GetAgent(ctx, agent); err != nil {
		return nil, err
	}
	m := history.DefaultModes()
	if modes != nil {
		m = *modes
	}
	sess := catalog.Session{ID: common.NewEventID(), Agent: agent, Actor: actor, Modes: m}
	if hooks.Authorize != nil {
		d, err := hooks.Authorize(ctx, catalog.AuthorizeRequest{Actor: actor, Op: catalog.OpSessionCreate, Target: &sess})
		if err != nil {
			return nil, err
		}
		if !d.Allow {
			return nil, fmt.Errorf("%w: %s", catalog.ErrForbidden, d.Reason)
		}
	}
	if hooks.BeforeSessionCreate != nil {
		ch, err := hooks.BeforeSessionCreate(ctx, &sess)
		if err := beforeChange(&sess, actor, ch, err); err != nil {
			return nil, err
		}
	}
	if err := sessions.CreateSession(ctx, sess); err != nil {
		return nil, err
	}
	if hooks.AfterSessionCreate != nil {
		hooks.AfterSessionCreate(ctx, &sess)
	}
	return &sess, nil
}

// postMessage opens an arc with the message and enqueues it for a worker. The
// opening USER_MESSAGE is written before the enqueue, so the log names the
// arc before anything works it. The arc ID is minted here, never by the
// client.
//
// Attachments are written to the session's media store — minted from the
// provider with the bare session ID as the namespace — before the opening
// event is persisted, so the log carries references, never bytes. Each
// attachment is checked against maxAttachmentBytes first; a refusal writes
// nothing.
func postMessage(ctx context.Context, p common.EventPersistor, q common.WorkEnqueuer, media common.MediaStoreProvider, sess *catalog.Session, parts []events.ContentPart, attachments []apiproto.AttachmentDTO, maxAttachmentBytes int, logger *slog.Logger) (string, []*events.Event, error) {
	arc := common.NewEventID()
	if len(attachments) > 0 && media == nil {
		return "", nil, errors.New("the server has no media store provider, attachments are not accepted")
	}
	for _, att := range attachments {
		raw, err := base64.StdEncoding.DecodeString(att.Data)
		if err != nil {
			return "", nil, fmt.Errorf("%w: decode: %v", ErrBadAttachment, err)
		}
		if err := apiproto.ValidateMediaIngest(att.Mime, len(raw), maxAttachmentBytes); err != nil {
			return "", nil, fmt.Errorf("%w: %v", ErrBadAttachment, err)
		}
		sessionMedia, err := media.Store(sess.ID)
		if err != nil {
			return "", nil, fmt.Errorf("mint the session media store: %w", err)
		}
		key, err := sessionMedia.Put(ctx, raw, att.Mime)
		if err != nil {
			return "", nil, fmt.Errorf("store attachment: %w", err)
		}
		sum := sha256.Sum256(raw)
		parts = append(parts, events.ContentPart{Media: &events.MediaRef{
			Key:    key,
			Mime:   att.Mime,
			Size:   int64(len(raw)),
			SHA256: hex.EncodeToString(sum[:]),
		}})
	}
	opening := &events.Event{
		SessionID:     sess.ID,
		AgentID:       sess.Agent,
		Typ:           events.UserMessageEventType,
		CorrelationID: &arc,
		Actor:         sess.Actor,
		Payload:       events.UserMessagePayload{Content: parts, Actor: sess.Actor},
	}
	stored, err := p.Persist(ctx, opening)
	if err != nil {
		return "", nil, err
	}
	if q != nil {
		if err := q.Enqueue(ctx, common.ArcRef{SessionID: sess.ID, ArcID: arc}, sess.Agent, stored[0].Seq); err != nil && logger != nil {
			logger.WarnContext(ctx, "enqueue failed, the message is logged", "arc", arc, "error", err)
		}
	}
	return arc, stored, nil
}

// cancelArc records a cancel for the named arc — or the session's latest open
// arc — and wakes any run holding it. It returns the resolved arc ID.
func cancelArc(ctx context.Context, p common.EventPersistor, q common.WorkEnqueuer, cancels CancelNotifier, src common.EventSource, sess *catalog.Session, arc, reason string) (string, int, error) {
	if arc == "" {
		h, err := fold(ctx, src, sess.ID)
		if err != nil {
			return "", 0, err
		}
		if len(h.Arcs) == 0 {
			return "", 0, errors.New("the session has no arc to cancel")
		}
		arc = h.Arcs[len(h.Arcs)-1].ID
	}
	var reasonPtr *string
	if reason != "" {
		reasonPtr = &reason
	}
	stored, err := p.Persist(ctx, &events.Event{
		SessionID: sess.ID, AgentID: sess.Agent, Typ: events.CancelEventType,
		CorrelationID: &arc, Actor: sess.Actor,
		Payload: events.CancelPayload{Reason: reasonPtr},
	})
	if err != nil {
		return "", 0, err
	}
	ref := common.ArcRef{SessionID: sess.ID, ArcID: arc}
	if cancels != nil {
		_ = cancels.NotifyCancel(ctx, ref)
	}
	if q != nil {
		_ = q.Enqueue(ctx, ref, sess.Agent, stored[0].Seq)
	}
	return arc, stored[0].Seq, nil
}

// answerInterrupt records the response to a pending interrupt of the session
// and enqueues the arc that raised it. It returns ErrInterruptNotFound when
// no pending interrupt in the session matches.
func answerInterrupt(ctx context.Context, p common.EventPersistor, q common.WorkEnqueuer, src common.EventSource, sess *catalog.Session, iid string, response any, isRejected bool) (int, error) {
	h, err := fold(ctx, src, sess.ID)
	if err != nil {
		return 0, err
	}
	for _, arc := range h.Arcs {
		for _, in := range arc.Interrupts {
			if in.ID != iid || in.ResolvedSeq != nil {
				continue
			}
			stored, err := p.Persist(ctx, &events.Event{
				SessionID: sess.ID, AgentID: sess.Agent, Typ: events.InterruptResponseEventType,
				CorrelationID: &arc.ID, Actor: sess.Actor,
				Payload: events.InterruptResponsePayload{
					CausationID: in.ID, Response: response, IsRejected: isRejected, Actor: sess.Actor,
				},
			})
			if err != nil {
				return 0, err
			}
			if q != nil {
				_ = q.Enqueue(ctx, common.ArcRef{SessionID: sess.ID, ArcID: arc.ID}, sess.Agent, stored[0].Seq)
			}
			return stored[0].Seq, nil
		}
	}
	return 0, ErrInterruptNotFound
}

// provideTaskInput answers a waiting task: requestID must be the pending
// INPUT_REQUESTED event's ID, and the answer is recorded as INPUT_PROVIDED on
// the arc that asked, which is then enqueued.
func provideTaskInput(ctx context.Context, p common.EventPersistor, q common.WorkEnqueuer, src common.EventSource, sess *catalog.Session, tid, requestID, input string) (int, error) {
	h, err := fold(ctx, src, sess.ID)
	if err != nil {
		return 0, err
	}
	task := h.Tasks[tid]
	if task == nil {
		return 0, ErrTaskNotFound
	}
	if task.Status != events.TaskStatusWaiting {
		return 0, ErrTaskNotWaiting
	}
	var pending *history.AsyncTaskEvent
	for i := range task.Events {
		if task.Events[i].Type == history.AsyncTaskEventInputRequested {
			pending = &task.Events[i]
		}
	}
	if pending == nil || pending.ID != requestID {
		return 0, ErrRequestIDMismatch
	}
	// The record lands on the arc the ask opened, which is where the answer
	// belongs: that arc exists, so the event attaches to it and opens no other.
	answerArc := task.CorrelationID
	if task.WaitingArc != nil {
		answerArc = *task.WaitingArc
	}
	stored, err := p.Persist(ctx, &events.Event{
		SessionID: sess.ID, AgentID: sess.Agent, Typ: events.AsyncTaskInputProvidedEventType,
		CorrelationID: &answerArc, Actor: sess.Actor,
		Payload: events.AsyncTaskInputProvidedPayload{CausationID: tid, Message: input},
	})
	if err != nil {
		return 0, err
	}
	if q != nil {
		_ = q.Enqueue(ctx, common.ArcRef{SessionID: sess.ID, ArcID: answerArc}, sess.Agent, stored[0].Seq)
	}
	return stored[0].Seq, nil
}

// cancelTask records a task-addressed cancel. The run's guarded writes refuse
// once the log shows it; the task's controller is reached through the run.
func cancelTask(ctx context.Context, p common.EventPersistor, sess *catalog.Session, tid, reason string) (int, error) {
	var reasonPtr *string
	if reason != "" {
		reasonPtr = &reason
	}
	stored, err := p.Persist(ctx, &events.Event{
		SessionID: sess.ID, AgentID: sess.Agent, Typ: events.CancelEventType,
		CorrelationID: &tid, Actor: sess.Actor,
		Payload: events.CancelPayload{Reason: reasonPtr, TaskID: &tid},
	})
	if err != nil {
		return 0, err
	}
	return stored[0].Seq, nil
}
