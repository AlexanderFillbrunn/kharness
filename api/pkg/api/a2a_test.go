package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"fillbrunn.ai/kube-agent/catalog/pkg/catalog"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
)

// POST /a2a/notify reports a pushed A2A task update into the shared log: the
// task is found across sessions, and a final state settles it with the
// pushed text.
func TestA2ANotifyRoute(t *testing.T) {
	srv, store, _, _, _ := newTestServer(t)

	// A session holding one started task, as the worker would have left it.
	if err := srv.Sessions.CreateSession(context.Background(), catalog.Session{ID: "s1", Agent: "agent-1"}); err != nil {
		t.Fatal(err)
	}
	arc := "arc-1"
	persist := common.AsSession("s1", common.AsAgent("agent-1", common.MintIdentity(store)))
	if _, err := persist.Persist(context.Background(),
		&events.Event{Typ: events.UserMessageEventType, CorrelationID: &arc, Payload: events.UserMessagePayload{Content: events.TextContent("go")}},
		&events.Event{ID: "task-1", Typ: events.AsyncTaskInvokeEventType, CorrelationID: &arc, Payload: events.AsyncTaskInvokePayload{TaskName: "research"}},
	); err != nil {
		t.Fatal(err)
	}

	post := func(body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/a2a/notify", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		return rec
	}

	rec := post(`{"kind":"task","id":"task-1","status":{"state":"completed","message":{"role":"agent","parts":[{"kind":"text","text":"done: 3"}]}}}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	_, evs, err := store.GetEventsForSession(context.Background(), "s1", common.ReadOptions{After: -1})
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, ev := range evs {
		if ev.Typ == events.AsyncTaskResultEventType {
			if pl, ok := ev.Payload.(events.AsyncTaskResultPayload); ok && pl.Outcome == events.AsyncTaskOutcomeSuccess && pl.Result == "done: 3" {
				found = true
			}
		}
	}
	if !found {
		t.Errorf("no ASYNC_TASK_RESULT with the pushed text; events: %v", evs)
	}

	// An unknown task is a 404.
	if rec := post(`{"kind":"task","id":"nope","status":{"state":"completed"}}`); rec.Code != http.StatusNotFound {
		t.Errorf("unknown task: status = %d, want 404; body = %s", rec.Code, rec.Body.String())
	}
}
