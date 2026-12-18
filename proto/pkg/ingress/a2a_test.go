package ingress

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"fillbrunn.ai/kube-agent/proto/pkg/events"
)

func TestParseNotificationBareTaskAndEnvelope(t *testing.T) {
	bare := `{"id":"task-1","status":{"state":"working","message":{"parts":[{"text":"halfway"}]}}}`
	n, err := ParseNotification([]byte(bare))
	if err != nil {
		t.Fatalf("bare: %v", err)
	}
	if n.TaskID != "task-1" || n.State != "working" || n.Message != "halfway" || n.Final {
		t.Errorf("bare = %+v", n)
	}

	envelope := `{"jsonrpc":"2.0","id":1,"result":{"id":"task-2","status":{"state":"completed"},"final":true}}`
	n, err = ParseNotification([]byte(envelope))
	if err != nil {
		t.Fatalf("envelope: %v", err)
	}
	if n.TaskID != "task-2" || n.State != "completed" || !n.Terminal() {
		t.Errorf("envelope = %+v, want a terminal completed notification", n)
	}

	if _, err := ParseNotification([]byte(`{"result":{}}`)); err == nil {
		t.Error("a task with no id was accepted")
	}
	if _, err := ParseNotification([]byte(`not json`)); err == nil {
		t.Error("non-JSON was accepted")
	}
}

func TestReportNotificationMapsFinalAndProgress(t *testing.T) {
	final := ReportNotification(Notification{TaskID: "t", State: "completed", Final: true, Message: "done"}, "invoke-1")
	if final.Typ != events.AsyncTaskResultEventType {
		t.Fatalf("final event type = %s, want ASYNC_TASK_RESULT", final.Typ)
	}
	pl := final.Payload.(events.AsyncTaskResultPayload)
	if pl.Outcome != events.AsyncTaskOutcomeSuccess || pl.CausationID != "invoke-1" || pl.Result != "done" {
		t.Errorf("final payload = %+v", pl)
	}

	failed := ReportNotification(Notification{TaskID: "t", State: "failed"}, "invoke-1")
	if failed.Payload.(events.AsyncTaskResultPayload).Outcome != events.AsyncTaskOutcomeFailed {
		t.Errorf("failed outcome = %s", failed.Payload.(events.AsyncTaskResultPayload).Outcome)
	}

	progress := ReportNotification(Notification{TaskID: "t", State: "working"}, "invoke-1")
	if progress.Typ != events.AsyncTaskEventEventType {
		t.Errorf("progress event type = %s, want ASYNC_TASK_EVENT", progress.Typ)
	}
}

func TestA2AWebhook(t *testing.T) {
	var appended []*events.Event
	w := &A2AWebhook{
		Resolve: func(externalRef string) (TaskResolution, error) {
			if externalRef == "known" {
				return TaskResolution{CausationID: "invoke-1"}, nil
			}
			if externalRef == "settled" {
				return TaskResolution{CausationID: "invoke-2", Settled: true}, nil
			}
			return TaskResolution{}, ErrNoSuchTask
		},
		Append: func(ev *events.Event) error { appended = append(appended, ev); return nil },
	}
	h := w.Handler()

	post := func(body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/a2a/notify", strings.NewReader(body))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	if rec := post(`{"id":"known","status":{"state":"working"}}`); rec.Code != http.StatusAccepted {
		t.Errorf("known task = %d, want 202", rec.Code)
	}
	if len(appended) != 1 || appended[0].Typ != events.AsyncTaskEventEventType {
		t.Fatalf("appended = %v, want one progress event", appended)
	}
	if rec := post(`{"id":"known","status":{"state":"completed"},"final":true}`); rec.Code != http.StatusAccepted {
		t.Errorf("final = %d, want 202", rec.Code)
	}
	if appended[1].Typ != events.AsyncTaskResultEventType {
		t.Errorf("final appended type = %s, want ASYNC_TASK_RESULT", appended[1].Typ)
	}
	if rec := post(`{"id":"nope","status":{"state":"working"}}`); rec.Code != http.StatusNotFound {
		t.Errorf("unknown task = %d, want 404", rec.Code)
	}
	if rec := post(`{"id":"settled","status":{"state":"working"}}`); rec.Code != http.StatusConflict {
		t.Errorf("settled task = %d, want 409", rec.Code)
	}
	if rec := post(`garbage`); rec.Code != http.StatusBadRequest {
		t.Errorf("garbage = %d, want 400", rec.Code)
	}
	req := httptest.NewRequest(http.MethodGet, "/a2a/notify", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("GET = %d, want 405", rec.Code)
	}
}

func TestResolveTaskInSession(t *testing.T) {
	tasks := []TaskRecord{{InvokeID: "i1", ExternalRef: "ext-1"}, {InvokeID: "i2", ExternalRef: "ext-2", Settled: true}}
	res, err := ResolveTaskInSession(tasks, "ext-2")
	if err != nil || res.CausationID != "i2" || !res.Settled {
		t.Errorf("ext-2 = %+v, %v", res, err)
	}
	if _, err := ResolveTaskInSession(tasks, "i1"); err != nil {
		t.Errorf("by invoke id: %v", err)
	}
	if _, err := ResolveTaskInSession(tasks, "nope"); !errors.Is(err, ErrNoSuchTask) {
		t.Errorf("nope err = %v, want ErrNoSuchTask", err)
	}
}
