package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/ingress"
)

// a2aNotify is the CLI's inbound side of A2A push notifications: a loopback
// listener the remote agent POSTs task updates to, registered per task via
// tasks/pushNotificationConfig/set. Each notification is turned into an
// ingress report, so it lands in the session log like any runner's report.
type a2aNotify struct {
	ln     net.Listener
	server *http.Server
	url    string
	source common.EventSource
}

// startA2ANotify serves the notification endpoint on a loopback ephemeral
// port and returns it; the caller passes its URL to each A2A agent config and
// closes it with Close.
func startA2ANotify(persistor common.EventPersistor, source common.EventSource, agentID string) (*a2aNotify, error) {
	reports, err := ingress.NewTaskReports(
		common.MintIdentity(persistor), source, remoteKinds{}, noopEnqueuer{})
	if err != nil {
		return nil, err
	}
	n := &a2aNotify{source: source}
	mux := http.NewServeMux()
	mux.HandleFunc("/a2a/notify", func(w http.ResponseWriter, r *http.Request) {
		n.handle(w, r, reports, agentID)
	})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("listen for A2A notifications: %w", err)
	}
	n.ln = ln
	n.server = &http.Server{Handler: mux}
	n.url = fmt.Sprintf("http://%s/a2a/notify", ln.Addr().String())
	go func() { _ = n.server.Serve(ln) }()
	return n, nil
}

// Close stops the listener; notifications arriving after it are lost, as they
// would be for a process that exited.
func (n *a2aNotify) Close() {
	_ = n.server.Close()
}

// handle decodes one push notification — a task object, bare or wrapped in a
// JSON-RPC envelope — routes it to the task it names by external ref, and
// reports it. A final state settles the task; anything else is progress.
func (n *a2aNotify) handle(w http.ResponseWriter, r *http.Request, reports *ingress.TaskReports, agentID string) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var note a2aNotification
	if err := json.Unmarshal(body, &note); err != nil {
		http.Error(w, "not a notification: "+err.Error(), http.StatusBadRequest)
		return
	}
	if note.Kind == "" && len(note.Params) > 0 {
		// A JSON-RPC envelope: the task object rides in params.
		_ = json.Unmarshal(note.Params, &note)
	}
	if note.ID == "" {
		http.Error(w, "notification names no task", http.StatusBadRequest)
		return
	}
	ctx := r.Context()
	taskID, err := taskForNotification(ctx, n.source, note.ID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	report := ingress.TaskReport{Message: note.text()}
	switch note.Status.State {
	case "completed":
		report.Kind, report.Outcome, report.Result = ingress.TaskReportCompleted, events.AsyncTaskOutcomeSuccess, note.text()
	case "failed":
		report.Kind, report.Outcome = ingress.TaskReportCompleted, events.AsyncTaskOutcomeFailed
	case "canceled":
		report.Kind, report.Outcome = ingress.TaskReportCompleted, events.AsyncTaskOutcomeCancelled
	default:
		report.Kind, report.Class = ingress.TaskReportNotification, "progress"
	}
	if err := reports.Report(ctx, common.TaskRef{SessionID: sessionID, ID: taskID}, agentID, report); err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// a2aNotification is the task object a server pushes, tolerant of the envelope
// some servers wrap it in.
type a2aNotification struct {
	Kind   string          `json:"kind"`
	ID     string          `json:"id"`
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

func (n *a2aNotification) text() string {
	var parts []string
	for _, p := range n.Status.Message.Parts {
		if p.Text != "" {
			parts = append(parts, p.Text)
		}
	}
	return strings.Join(parts, "\n")
}

// taskForNotification finds the internal task a notification names: by the
// launch result's external ref (the ID the server assigned), or by the invoke
// event's own ID (the task ID we sent as the A2A taskId, which a server that
// keeps it notifies under — and which can arrive before the launch result is
// persisted, since a server may push the moment the config is set).
func taskForNotification(ctx context.Context, source common.EventSource, id string) (string, error) {
	_, evs, err := source.GetEventsForSession(ctx, sessionID, common.ReadOptions{After: -1})
	if err != nil {
		return "", err
	}
	for _, ev := range evs {
		switch ev.Typ {
		case events.AsyncTaskLaunchResultEventType:
			if pl, ok := ev.Payload.(events.AsyncTaskLaunchResultPayload); ok && pl.ExternalRef == id {
				return pl.CausationID, nil
			}
		case events.AsyncTaskInvokeEventType:
			if ev.ID == id {
				return id, nil
			}
		}
	}
	return "", fmt.Errorf("session %s holds no task named %s", sessionID, id)
}

// remoteKinds answers any task kind by name: the kinds of remote A2A agents
// are declared on their cards, not in the CLI's config, so the report path
// accepts whatever the log names, with a default progress class.
type remoteKinds struct{}

func (remoteKinds) All() []common.TaskMetadata { return nil }

func (remoteKinds) Get(name string) (common.TaskMetadata, bool) {
	return common.TaskMetadata{
		Name: name,
		Notifications: map[string]common.NotificationClass{
			"progress": {Visibility: events.LLMVisibilityAsMessage},
		},
	}, true
}

// noopEnqueuer stands in for a work queue: the CLI runs no worker, so an arc a
// report opens is recorded but nobody re-works it in-process.
type noopEnqueuer struct{}

func (noopEnqueuer) Enqueue(context.Context, common.ArcRef, string, int) error { return nil }
