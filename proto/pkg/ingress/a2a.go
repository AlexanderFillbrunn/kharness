package ingress

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"fillbrunn.ai/kube-agent/proto/pkg/events"
)

// ErrNoSuchTask is reported as 404 when a push notification names a task the
// session's log does not hold.
var ErrNoSuchTask = errors.New("no such task in this session")

// ErrTaskSettled is reported as 409 when a notification arrives for a task
// that already reached a final state.
var ErrTaskSettled = errors.New("task already settled")

// Notification is one A2A push notification, normalized from either a bare
// task object or a JSON-RPC envelope wrapping one.
type Notification struct {
	// TaskID is the vendor's task ID, as the launch result recorded it.
	TaskID string
	// State is the task's lifecycle state (submitted, working, completed, ...).
	State string
	// Final marks the last notification of the task.
	Final bool
	// Message is the status message's text, when the vendor sent one.
	Message string
}

// ParseNotification decodes a push notification body: a bare A2A task object
// or a JSON-RPC response envelope whose result is the task.
func ParseNotification(body []byte) (Notification, error) {
	var probe map[string]json.RawMessage
	if err := json.Unmarshal(body, &probe); err != nil {
		return Notification{}, fmt.Errorf("notification is not JSON: %w", err)
	}
	raw := probe["result"]
	if len(raw) == 0 {
		raw = body
	}
	var task struct {
		ID     string `json:"id"`
		Status struct {
			State   string `json:"state"`
			Message *struct {
				Parts []struct {
					Text string `json:"text"`
				} `json:"parts"`
			} `json:"message"`
		} `json:"status"`
		Final bool `json:"final"`
	}
	if err := json.Unmarshal(raw, &task); err != nil {
		return Notification{}, fmt.Errorf("notification carries no task object: %w", err)
	}
	if task.ID == "" {
		return Notification{}, errors.New("notification names no task id")
	}
	n := Notification{TaskID: task.ID, State: task.Status.State, Final: task.Final}
	if task.Status.Message != nil {
		for _, part := range task.Status.Message.Parts {
			n.Message += part.Text
		}
	}
	return n, nil
}

// Terminal reports whether the state ends the task's lifecycle.
func (n Notification) Terminal() bool {
	return n.Final || n.State == "completed" || n.State == "failed" ||
		n.State == "canceled" || n.State == "rejected"
}

// ReportNotification maps a notification to the log event it becomes: a final
// state settles the task with an outcome, anything else is a progress event.
// causationID is the task's ASYNC_TASK_INVOKE event ID, from ResolveTaskInSession.
func ReportNotification(n Notification, causationID string) *events.Event {
	if n.Terminal() {
		outcome := events.AsyncTaskOutcomeSuccess
		if n.State == "failed" || n.State == "rejected" {
			outcome = events.AsyncTaskOutcomeFailed
		}
		if n.State == "canceled" {
			outcome = events.AsyncTaskOutcomeCancelled
		}
		return &events.Event{
			Typ:     events.AsyncTaskResultEventType,
			Payload: events.AsyncTaskResultPayload{CausationID: causationID, Result: n.Message, Outcome: outcome},
		}
	}
	return &events.Event{
		Typ: events.AsyncTaskEventEventType,
		Payload: events.AsyncTaskEventPayload{
			CausationID:   causationID,
			Class:         "a2a/" + n.State,
			Payload:       map[string]any{"task_id": n.TaskID, "state": n.State, "message": n.Message},
			LLMVisibility: events.LLMVisibilityAsMessage,
		},
	}
}

// TaskResolution is what ResolveTaskInSession answers for a vendor task ID.
type TaskResolution struct {
	// CausationID is the task's ASYNC_TASK_INVOKE event ID.
	CausationID string
	// Settled is true once the task reached a final state.
	Settled bool
}

// ResolveTaskInSession finds the task a vendor task ID addresses: by the
// launch result's external_ref, falling back to the invoke ID.
func ResolveTaskInSession(tasks []TaskRecord, externalRef string) (TaskResolution, error) {
	for _, t := range tasks {
		if t.ExternalRef == externalRef || t.InvokeID == externalRef {
			return TaskResolution{CausationID: t.InvokeID, Settled: t.Settled}, nil
		}
	}
	return TaskResolution{}, ErrNoSuchTask
}

// TaskRecord is the sliver of a session's task list the webhook resolves
// against.
type TaskRecord struct {
	InvokeID    string
	ExternalRef string
	Settled     bool
}

// A2AWebhook serves POSTed A2A push notifications: it resolves the task in
// the session, maps the notification to an event and appends it. 404 for an
// unknown task, 409 for a settled one.
type A2AWebhook struct {
	// Resolve maps the notification's task ID to the session's task.
	Resolve func(externalRef string) (TaskResolution, error)
	// Append writes the mapped event to the log.
	Append func(ev *events.Event) error
}

// Handler returns the webhook's HTTP handler.
func (w *A2AWebhook) Handler() http.Handler {
	return http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(rw, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var raw json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&raw); err != nil {
			http.Error(rw, "body is not JSON", http.StatusBadRequest)
			return
		}
		notif, err := ParseNotification(raw)
		if err != nil {
			http.Error(rw, err.Error(), http.StatusBadRequest)
			return
		}
		res, err := w.Resolve(notif.TaskID)
		if errors.Is(err, ErrNoSuchTask) {
			http.Error(rw, err.Error(), http.StatusNotFound)
			return
		}
		if err != nil {
			http.Error(rw, err.Error(), http.StatusInternalServerError)
			return
		}
		if res.Settled {
			http.Error(rw, ErrTaskSettled.Error(), http.StatusConflict)
			return
		}
		if err := w.Append(ReportNotification(notif, res.CausationID)); err != nil {
			http.Error(rw, err.Error(), http.StatusInternalServerError)
			return
		}
		rw.WriteHeader(http.StatusAccepted)
	})
}
