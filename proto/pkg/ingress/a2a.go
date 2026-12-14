package ingress

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
)

// This file is the inbound side of A2A task updates, in transport-neutral
// form: a push webhook's task object and an in-band stream's status event both
// reduce to one Notification, and both are reported the same way. Hosts
// serve A2AWebhook where a remote agent can reach them (a loopback listener in
// a single-process tool, the API service in a multi-service deployment) and
// hand stream events to ReportNotification directly.

// ErrNoSuchTask is returned (wrapped) when no session's log holds the task a
// notification names; hosts map it to a 404.
var ErrNoSuchTask = errors.New("no such task")

// Notification is one A2A task update: which task, its state, whether it is
// the final one, and the text its status message carries.
type Notification struct {
	TaskID string
	State  string
	Final  bool
	Text   string
}

// TaskResolver maps the task ID a notification names to the task's ref. A
// server may name the ID it assigned (the launch result's external ref) or the
// client's own task ID it was sent as the A2A taskId.
type TaskResolver func(ctx context.Context, id string) (common.TaskRef, error)

// ResolveTaskInSession resolves a notification's task ID within one session's
// log: by the launch result's external ref, or by the invoke event's own ID.
func ResolveTaskInSession(ctx context.Context, source common.EventSource, sessionID, id string) (common.TaskRef, error) {
	_, evs, err := source.GetEventsForSession(ctx, sessionID, common.ReadOptions{After: -1})
	if err != nil {
		return common.TaskRef{}, err
	}
	for _, ev := range evs {
		switch ev.Typ {
		case events.AsyncTaskLaunchResultEventType:
			if pl, ok := ev.Payload.(events.AsyncTaskLaunchResultPayload); ok && pl.ExternalRef == id {
				return common.TaskRef{SessionID: sessionID, ID: pl.CausationID}, nil
			}
		case events.AsyncTaskInvokeEventType:
			if ev.ID == id {
				return common.TaskRef{SessionID: sessionID, ID: id}, nil
			}
		}
	}
	return common.TaskRef{}, fmt.Errorf("%w: session %s holds no task named %s", ErrNoSuchTask, sessionID, id)
}

// ReportNotification records one A2A task update: a final state settles the
// task (COMPLETED with the matching outcome), anything else is progress.
func (r *TaskReports) ReportNotification(ctx context.Context, resolve TaskResolver, agentID string, note Notification) error {
	ref, err := resolve(ctx, note.TaskID)
	if err != nil {
		return err
	}
	report := TaskReport{Message: note.Text}
	switch note.State {
	case "completed":
		report.Kind, report.Outcome, report.Result = TaskReportCompleted, events.AsyncTaskOutcomeSuccess, note.Text
	case "failed":
		report.Kind, report.Outcome = TaskReportCompleted, events.AsyncTaskOutcomeFailed
	case "canceled":
		report.Kind, report.Outcome = TaskReportCompleted, events.AsyncTaskOutcomeCancelled
	default:
		report.Kind, report.Class = TaskReportNotification, "progress"
	}
	return r.Report(ctx, ref, agentID, report)
}

// A2AWebhook returns an http.Handler that serves POSTed A2A push
// notifications: a task object, bare or wrapped in a JSON-RPC envelope, whose
// status message text rides in parts. Unknown tasks are a 404, refused
// reports a 409, malformed bodies a 400.
func A2AWebhook(reports *TaskReports, resolve TaskResolver, agentID string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		note, err := DecodeNotification(body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := reports.ReportNotification(r.Context(), resolve, agentID, note); err != nil {
			status := http.StatusConflict
			if errors.Is(err, ErrNoSuchTask) {
				status = http.StatusNotFound
			}
			http.Error(w, err.Error(), status)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
}

// DecodeNotification reads one push body into a Notification, unwrapping a
// JSON-RPC envelope (the task object in params) when present. Exported so a
// host that needs the task ID before delegating (e.g. to pick the agent a
// report is worked under) can decode once and report directly.
func DecodeNotification(body []byte) (Notification, error) {
	var raw struct {
		Kind   string          `json:"kind"`
		ID     json.RawMessage `json:"id"` // string in a task object, number in a JSON-RPC envelope
		Final  bool            `json:"final"`
		Params json.RawMessage `json:"params"`
		Status struct {
			State   string `json:"state"`
			Message struct {
				Parts []struct {
					Text string `json:"text"`
				} `json:"parts"`
			} `json:"message"`
		} `json:"status"`
	}
	if err := json.Unmarshal(body, &raw); err != nil {
		return Notification{}, fmt.Errorf("not a notification: %w", err)
	}
	if raw.Kind == "" && len(raw.Params) > 0 {
		// A JSON-RPC envelope: the task object rides in params, and the
		// envelope's own (numeric) id is not the task's.
		raw.ID = nil
		if err := json.Unmarshal(raw.Params, &raw); err != nil {
			return Notification{}, fmt.Errorf("not a notification: %w", err)
		}
	}
	id := strings.Trim(string(raw.ID), `"`)
	if id == "" || id == "null" {
		return Notification{}, fmt.Errorf("notification names no task")
	}
	var parts []string
	for _, p := range raw.Status.Message.Parts {
		if p.Text != "" {
			parts = append(parts, p.Text)
		}
	}
	return Notification{
		TaskID: id,
		State:  raw.Status.State,
		Final:  raw.Final,
		Text:   strings.Join(parts, "\n"),
	}, nil
}

// RemoteKinds is a MetadataSource that answers any task kind by name with a
// default progress class: the kinds of remote A2A agents are declared on
// their cards, not in the host's config, so the report path accepts whatever
// the log names.
type RemoteKinds struct{}

// All returns nothing; kinds are resolved by name only.
func (RemoteKinds) All() []common.TaskMetadata { return nil }

// Get answers any name as a kind with a progress notification class.
func (RemoteKinds) Get(name string) (common.TaskMetadata, bool) {
	return common.TaskMetadata{
		Name: name,
		Notifications: map[string]common.NotificationClass{
			"progress": {Visibility: events.LLMVisibilityAsMessage},
		},
	}, true
}
