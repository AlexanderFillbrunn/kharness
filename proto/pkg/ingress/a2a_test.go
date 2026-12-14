package ingress_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/ingress"
)

// a2aReports builds a TaskReports over a running task, the way a host wires
// the shared webhook.
func a2aReports(t *testing.T, store *logStore) *ingress.TaskReports {
	t.Helper()
	reports, err := ingress.NewTaskReports(store, store, taskRegistry(t), &recordingEnqueuer{})
	if err != nil {
		t.Fatal(err)
	}
	return reports
}

func a2aResolve(store *logStore) ingress.TaskResolver {
	return func(ctx context.Context, id string) (common.TaskRef, error) {
		return ingress.ResolveTaskInSession(ctx, store, testSessionID, id)
	}
}

// eventsOf returns the store's persisted events of one type.
func eventsOf(store *logStore, typ events.EventType) []*events.Event {
	var out []*events.Event
	for _, ev := range store.events {
		if ev.Typ == typ {
			out = append(out, ev)
		}
	}
	return out
}

// A pushed final task settles the task: the log gains an ASYNC_TASK_RESULT
// with the pushed text and outcome.
func TestA2AWebhookFinalTaskSettles(t *testing.T) {
	store := runningTaskStore(t)
	reports := a2aReports(t, store)
	handler := ingress.A2AWebhook(reports, a2aResolve(store), testAgentID)

	body := `{"kind":"task","id":"task-1","status":{"state":"completed","message":{"role":"agent","parts":[{"kind":"text","text":"done: 5 findings"}]}}}`
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/a2a/notify", strings.NewReader(body)))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	results := eventsOf(store, events.AsyncTaskResultEventType)
	if len(results) != 1 {
		t.Fatalf("persisted %d ASYNC_TASK_RESULT events, want 1; log = %s", len(results), store.types())
	}
	pl, ok := results[0].Payload.(events.AsyncTaskResultPayload)
	if !ok || pl.Outcome != events.AsyncTaskOutcomeSuccess || pl.Result != "done: 5 findings" {
		t.Errorf("payload = %+v", results[0].Payload)
	}
}

// A JSON-RPC envelope is unwrapped, and a non-final state is progress, not a
// settle.
func TestA2AWebhookEnvelopeAndProgress(t *testing.T) {
	store := runningTaskStore(t)
	reports := a2aReports(t, store)
	handler := ingress.A2AWebhook(reports, a2aResolve(store), testAgentID)

	body := `{"jsonrpc":"2.0","id":7,"method":"tasks/pushNotification","params":{"kind":"task","id":"task-1","status":{"state":"working","message":{"parts":[{"text":"halfway"}]}}}}`
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/a2a/notify", strings.NewReader(body)))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if got := eventsOf(store, events.AsyncTaskResultEventType); len(got) != 0 {
		t.Errorf("a working state settled the task: %s", store.types())
	}
	notes := eventsOf(store, events.AsyncTaskEventEventType)
	if len(notes) != 1 {
		t.Fatalf("no progress event persisted; log = %s", store.types())
	}
	if pl, ok := notes[0].Payload.(events.AsyncTaskEventPayload); !ok || pl.Payload != "halfway" {
		t.Errorf("progress payload = %+v", notes[0].Payload)
	}
}

// An unknown task is a 404; a malformed body a 400.
func TestA2AWebhookRefusals(t *testing.T) {
	store := runningTaskStore(t)
	reports := a2aReports(t, store)
	handler := ingress.A2AWebhook(reports, a2aResolve(store), testAgentID)

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/a2a/notify", strings.NewReader(`{"kind":"task","id":"nope","status":{"state":"completed"}}`)))
	if rec.Code != http.StatusNotFound {
		t.Errorf("unknown task: status = %d, want 404", rec.Code)
	}
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/a2a/notify", strings.NewReader(`not json`)))
	if rec.Code != http.StatusBadRequest {
		t.Errorf("bad body: status = %d, want 400", rec.Code)
	}
}

// DecodeNotification exposes the task ID for hosts that resolve before
// delegating.
func TestDecodeNotification(t *testing.T) {
	note, err := ingress.DecodeNotification([]byte(`{"kind":"task","id":"t-9","status":{"state":"failed"}}`))
	if err != nil {
		t.Fatal(err)
	}
	if note.TaskID != "t-9" || note.State != "failed" {
		t.Errorf("note = %+v", note)
	}
	if _, err := ingress.DecodeNotification([]byte(`{"kind":"task"}`)); err == nil {
		t.Error("a notification with no task ID decoded fine")
	}
}
