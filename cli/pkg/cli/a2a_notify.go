package cli

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"strings"

	"github.com/a2aproject/a2a-go/a2a"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/ingress"
)

// a2aNotify is the CLI's in-process inbound side of A2A push notifications: a
// loopback listener the remote agent POSTs task updates to, registered per
// task via tasks/pushNotificationConfig/set. The endpoint itself is the shared
// ingress webhook; each notification is reported into the session log like any
// runner's report. Used in a2a_callback mode "in_process" (the default).
type a2aNotify struct {
	ln     net.Listener
	server *http.Server
	url    string
}

// startA2ANotify serves the shared A2A webhook on a loopback ephemeral port
// and returns it; the caller advertises its URL to each A2A agent and closes
// it with Close.
func startA2ANotify(persistor common.EventPersistor, source common.EventSource, agentID string) (*a2aNotify, error) {
	reports, err := newA2AReports(persistor, source)
	if err != nil {
		return nil, err
	}
	resolve := func(ctx context.Context, id string) (common.TaskRef, error) {
		return ingress.ResolveTaskInSession(ctx, source, sessionID, id)
	}
	handler := ingress.A2AWebhook(reports, resolve, agentID)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("listen for A2A notifications: %w", err)
	}
	n := &a2aNotify{ln: ln, server: &http.Server{Handler: handler}}
	n.url = fmt.Sprintf("http://%s/a2a/notify", ln.Addr().String())
	go func() { _ = n.server.Serve(ln) }()
	return n, nil
}

// Close stops the listener; notifications arriving after it are lost, as they
// would be for a process that exited.
func (n *a2aNotify) Close() {
	_ = n.server.Close()
}

// newA2AReports builds the ingress report path over the CLI's store: the
// persistor mints identity (the FileStore refuses anonymous events), kinds
// come from the remote cards (RemoteKinds), and the queue is a no-op — the CLI
// runs no worker, so an arc a report opens is recorded but not re-worked
// in-process.
func newA2AReports(persistor common.EventPersistor, source common.EventSource) (*ingress.TaskReports, error) {
	return ingress.NewTaskReports(common.MintIdentity(persistor), source, ingress.RemoteKinds{}, noopEnqueuer{})
}

// a2aStreamSink returns the sink for a2a_callback mode "stream": every
// streamed A2A event is mapped to a neutral notification and reported into
// the session log through the shared ingress path — the same reports the
// webhook produces.
func a2aStreamSink(persistor common.EventPersistor, source common.EventSource, agentID string) (agent.A2AStreamSink, error) {
	reports, err := newA2AReports(persistor, source)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context, ref common.TaskRef, ev a2a.Event) error {
		note := a2aEventNotification(ev)
		note.TaskID = ref.ID // resolve by the invoke event, which is in the log before the stream starts
		return reports.ReportNotification(ctx, func(ctx context.Context, id string) (common.TaskRef, error) {
			return ingress.ResolveTaskInSession(ctx, source, sessionID, id)
		}, agentID, note)
	}, nil
}

// a2aEventNotification maps one streamed A2A event to a neutral notification.
func a2aEventNotification(ev a2a.Event) ingress.Notification {
	switch e := ev.(type) {
	case *a2a.Task:
		return ingress.Notification{TaskID: string(e.ID), State: string(e.Status.State), Text: messageText(e.Status.Message)}
	case *a2a.TaskStatusUpdateEvent:
		return ingress.Notification{TaskID: string(e.TaskID), State: string(e.Status.State), Final: e.Final, Text: messageText(e.Status.Message)}
	case *a2a.TaskArtifactUpdateEvent:
		return ingress.Notification{TaskID: string(e.TaskID)}
	case *a2a.Message:
		return ingress.Notification{TaskID: string(e.TaskID), Text: messageText(e)}
	}
	return ingress.Notification{}
}

// messageText joins an A2A message's text parts.
func messageText(m *a2a.Message) string {
	if m == nil {
		return ""
	}
	var parts []string
	for _, p := range m.Parts {
		if t, ok := p.(a2a.TextPart); ok && t.Text != "" {
			parts = append(parts, t.Text)
		}
	}
	return strings.Join(parts, "\n")
}

// noopEnqueuer stands in for a work queue: the CLI runs no worker, so an arc a
// report opens is recorded but nobody re-works it in-process.
type noopEnqueuer struct{}

func (noopEnqueuer) Enqueue(context.Context, common.ArcRef, string, int) error { return nil }
