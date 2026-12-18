package cli

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/a2aproject/a2a-go/a2a"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/proto/pkg/ingress"
)

// a2aCallback validates the a2a_callback config and returns the agent-side
// callback. An unknown mode is a usage error.
func a2aCallback(cfg A2ACallbackConfig) (agent.A2ACallback, error) {
	out := agent.A2ACallback{Mode: cfg.Mode, APIURL: cfg.APIURL}
	switch out.Mode {
	case "", agent.A2ACallbackInProcess, agent.A2ACallbackAPI, agent.A2ACallbackStream:
		return out, nil
	default:
		return agent.A2ACallback{}, fmt.Errorf("a2a_callback.mode %q is unknown (want %s, %s or %s)",
			cfg.Mode, agent.A2ACallbackInProcess, agent.A2ACallbackAPI, agent.A2ACallbackStream)
	}
}

// a2aWebhookHandler builds the HTTP handler for A2A push notifications in
// in_process mode; in api and stream mode it returns nil — the controller
// then registers the api's public URL or streams, and nothing listens here.
// The pushController starts a loopback listener for the handler lazily, on
// the first task start, and closes it on Stop.
func a2aWebhookHandler(ctx context.Context, callback agent.A2ACallback, h *history.History, persistor common.EventPersistor) http.Handler {
	if callback.Mode != "" && callback.Mode != agent.A2ACallbackInProcess {
		return nil
	}
	resolve := func(externalRef string) (ingress.TaskResolution, error) {
		var records []ingress.TaskRecord
		for _, t := range h.TasksInOrder() {
			records = append(records, ingress.TaskRecord{
				InvokeID:    t.ID,
				ExternalRef: t.ExternalRef,
				Settled:     t.Status == events.TaskStatusSuccess || t.Status == events.TaskStatusFailed || t.Status == events.TaskStatusCancelled,
			})
		}
		return ingress.ResolveTaskInSession(records, externalRef)
	}
	appendEv := func(ev *events.Event) error {
		ev.ID = common.NewEventID()
		ev.Timestamp = time.Now()
		_, err := persistor.Persist(ctx, ev)
		return err
	}
	return (&ingress.A2AWebhook{Resolve: resolve, Append: appendEv}).Handler()
}

// stopControllers stops every task-source controller that holds resources
// (loopback listeners, open streams).
func stopControllers(ctx context.Context, srcs []agent.TaskSourceResult) {
	for _, src := range srcs {
		if s, ok := src.Controller.(common.Stopper); ok {
			_ = s.Stop(ctx)
		}
	}
}

// a2aStreamSink reports a streamed A2A event in-process by appending the
// mapped event to the log.
func a2aStreamSink(persistor common.EventPersistor) agent.A2AStreamSink {
	return func(ctx context.Context, ref common.TaskRef, ev a2a.Event) {
		n := ingress.Notification{}
		switch e := ev.(type) {
		case *a2a.TaskStatusUpdateEvent:
			n.TaskID = string(e.TaskID)
			n.State = string(e.Status.State)
			n.Final = e.Final
			if e.Status.Message != nil {
				for _, p := range e.Status.Message.Parts {
					if t, ok := p.(*a2a.TextPart); ok {
						n.Message += t.Text
					}
				}
			}
		case *a2a.Task:
			n.TaskID = string(e.ID)
			n.State = string(e.Status.State)
		default:
			return
		}
		evOut := ingress.ReportNotification(n, ref.ID)
		evOut.ID = common.NewEventID()
		evOut.Timestamp = time.Now()
		if _, err := persistor.Persist(ctx, evOut); err != nil {
			return
		}
	}
}
