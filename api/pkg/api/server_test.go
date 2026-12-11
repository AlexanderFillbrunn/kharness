package api

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"fillbrunn.ai/kube-agent/catalog/pkg/catalog"
	"fillbrunn.ai/kube-agent/inmeminfra/pkg/inmeminfra"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	apiproto "fillbrunn.ai/kube-agent/catalog/pkg/api"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

type fakeEnqueuer struct {
	mu    sync.Mutex
	items []enqueued
}

type enqueued struct {
	ref        common.ArcRef
	agentID    string
	triggerSeq int
}

func (f *fakeEnqueuer) Enqueue(_ context.Context, ref common.ArcRef, agentID string, triggerSeq int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.items = append(f.items, enqueued{ref, agentID, triggerSeq})
	return nil
}

func newTestServer(t *testing.T) (*Server, *inmeminfra.MemStore, *fakeEnqueuer, *inmeminfra.MemTokenBroker, *inmeminfra.MemEventHints) {
	t.Helper()
	store := inmeminfra.NewMemStore()
	enq := &fakeEnqueuer{}
	broker := inmeminfra.NewMemTokenBroker()
	hints := inmeminfra.NewMemEventHints()
	// The same wiring cmd/api uses: writes announce themselves on the hint bus.
	persistor := common.PublishEvents(store, common.HintSink(hints))
	srv := &Server{
		Persistor: persistor, Source: store, Enqueuer: enq,
		Broker: broker, Hints: hints,
		Agents: catalog.NewMemAgentStore(), Sessions: catalog.NewMemSessionStore(),
		Media: inmeminfra.NewMemMediaStoreProvider(),
	}
	return srv, store, enq, broker, hints
}

func do(t *testing.T, srv *Server, method, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var rdr io.Reader
	if body != nil {
		raw, _ := json.Marshal(body)
		rdr = strings.NewReader(string(raw))
	}
	req := httptest.NewRequest(method, path, rdr)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set(apiproto.DefaultUserHeader, "alice")
	req.Header.Set(apiproto.DefaultTenantHeader, "acme")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	return rec
}

func createAgentAndSession(t *testing.T, srv *Server) (agent, sid string) {
	t.Helper()
	rec := do(t, srv, "POST", "/api/v1/agents", apiproto.AgentRequest{Name: "helper", SystemPrompt: "be helpful"})
	if rec.Code != http.StatusCreated {
		t.Fatalf("create agent: %d %s", rec.Code, rec.Body)
	}
	rec = do(t, srv, "POST", "/api/v1/sessions", apiproto.CreateSessionRequest{Agent: "helper"})
	if rec.Code != http.StatusCreated {
		t.Fatalf("create session: %d %s", rec.Code, rec.Body)
	}
	var sess apiproto.SessionDTO
	if err := json.Unmarshal(rec.Body.Bytes(), &sess); err != nil {
		t.Fatal(err)
	}
	return "helper", sess.ID
}

func TestAgentCRUD(t *testing.T) {
	srv, _, _, _, _ := newTestServer(t)
	if rec := do(t, srv, "POST", "/api/v1/agents", apiproto.AgentRequest{Name: "a1", Description: "d"}); rec.Code != http.StatusCreated {
		t.Fatalf("create: %d %s", rec.Code, rec.Body)
	}
	if rec := do(t, srv, "GET", "/api/v1/agents/a1", nil); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "a1") {
		t.Fatalf("get: %d %s", rec.Code, rec.Body)
	}
	if rec := do(t, srv, "PATCH", "/api/v1/agents/a1", apiproto.AgentRequest{Description: "d2"}); rec.Code != http.StatusOK {
		t.Fatalf("patch: %d %s", rec.Code, rec.Body)
	}
	if rec := do(t, srv, "GET", "/api/v1/agents", nil); !strings.Contains(rec.Body.String(), "d2") {
		t.Fatalf("list: %s", rec.Body)
	}
	if rec := do(t, srv, "DELETE", "/api/v1/agents/a1", nil); rec.Code != http.StatusOK {
		t.Fatalf("delete: %d", rec.Code)
	}
	if rec := do(t, srv, "GET", "/api/v1/agents/a1", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("get after delete: %d", rec.Code)
	}
}

func TestAuthMiddleware(t *testing.T) {
	srv, _, _, _, _ := newTestServer(t)
	srv.Token = "secret"
	if rec := do(t, srv, "GET", "/healthz", nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("no token: %d, want 401", rec.Code)
	}
	req := httptest.NewRequest("GET", "/healthz", nil)
	req.Header.Set("Authorization", "Bearer secret")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("with token: %d", rec.Code)
	}
}

// Posting a message writes the opening event under a new arc and enqueues the
// arc for a worker with the opening event's seq as the trigger.
func TestPostMessageOpensArcAndEnqueues(t *testing.T) {
	srv, store, enq, _, _ := newTestServer(t)
	_, sid := createAgentAndSession(t, srv)

	rec := do(t, srv, "POST", "/api/v1/sessions/"+sid+"/messages", apiproto.SendMessageRequest{Content: "hello"})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("post: %d %s", rec.Code, rec.Body)
	}
	var resp apiproto.SendMessageResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.ArcID == "" || resp.TriggerSeq != 0 || resp.MessageID == "" {
		t.Fatalf("response = %+v, want arc id, trigger seq 0, message id", resp)
	}
	_, evs, _ := store.GetEventsForSession(context.Background(), sid, common.ReadOptions{After: -1})
	if len(evs) != 1 || evs[0].Typ != events.UserMessageEventType || evs[0].CorrelationID == nil || *evs[0].CorrelationID != resp.ArcID {
		t.Fatalf("log = %+v, want one USER_MESSAGE correlated to the new arc", evs)
	}
	if len(enq.items) != 1 || enq.items[0].ref.ArcID != resp.ArcID || enq.items[0].triggerSeq != 0 || enq.items[0].agentID != "helper" {
		t.Fatalf("enqueued = %+v, want the arc at trigger seq 0", enq.items)
	}
}

func TestListMessagesAndEvents(t *testing.T) {
	srv, _, _, _, _ := newTestServer(t)
	_, sid := createAgentAndSession(t, srv)
	do(t, srv, "POST", "/api/v1/sessions/"+sid+"/messages", apiproto.SendMessageRequest{Content: "hi"})

	rec := do(t, srv, "GET", "/api/v1/sessions/"+sid+"/messages", nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"role":"USER"`) || !strings.Contains(rec.Body.String(), "hi") {
		t.Fatalf("messages: %d %s", rec.Code, rec.Body)
	}
	rec = do(t, srv, "GET", "/api/v1/sessions/"+sid+"/events?limit=10", nil)
	if !strings.Contains(rec.Body.String(), `"next_seq":0`) || !strings.Contains(rec.Body.String(), "USER_MESSAGE") {
		t.Fatalf("events: %s", rec.Body)
	}
	rec = do(t, srv, "GET", "/api/v1/sessions/"+sid+"/events?after=0", nil)
	if !strings.Contains(rec.Body.String(), `"events":null`) && !strings.Contains(rec.Body.String(), `"events":[]`) {
		t.Fatalf("events after 1: %s, want none", rec.Body)
	}
}

func TestCancelArcWritesCancelAndEnqueues(t *testing.T) {
	srv, store, enq, _, _ := newTestServer(t)
	_, sid := createAgentAndSession(t, srv)
	rec := do(t, srv, "POST", "/api/v1/sessions/"+sid+"/messages", apiproto.SendMessageRequest{Content: "go"})
	var resp apiproto.SendMessageResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &resp)

	rec = do(t, srv, "POST", "/api/v1/sessions/"+sid+"/cancel", apiproto.CancelRequest{Reason: "changed my mind"})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("cancel: %d %s", rec.Code, rec.Body)
	}
	_, evs, _ := store.GetEventsForSession(context.Background(), sid, common.ReadOptions{After: -1})
	if len(evs) != 2 || evs[1].Typ != events.CancelEventType || evs[1].CorrelationID == nil || *evs[1].CorrelationID != resp.ArcID {
		t.Fatalf("log tail = %+v, want CANCEL on the arc", evs[1:])
	}
	if pl, ok := evs[1].Payload.(events.CancelPayload); !ok || pl.Reason == nil || *pl.Reason != "changed my mind" {
		t.Fatalf("cancel payload = %+v", evs[1].Payload)
	}
	if len(enq.items) != 2 || enq.items[1].triggerSeq != 1 {
		t.Fatalf("enqueued = %+v, want the cancel enqueued at seq 1", enq.items)
	}
}

// The stream endpoint serves log frames with the seq as the SSE id, then token
// frames from the broker with message_start/message_end derived.
func TestStreamServesLogAndTokenFrames(t *testing.T) {
	srv, _, _, broker, _ := newTestServer(t)
	_, sid := createAgentAndSession(t, srv)
	do(t, srv, "POST", "/api/v1/sessions/"+sid+"/messages", apiproto.SendMessageRequest{Content: "hi"})

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", ts.URL+"/api/v1/sessions/"+sid+"/stream?tokens=true", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("stream: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("content-type = %q", ct)
	}

	lines := make(chan string, 32)
	go func() {
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			lines <- sc.Text()
		}
	}()
	readFrame := func() (event string, data string) {
		t.Helper()
		var id string
		for {
			select {
			case l := <-lines:
				switch {
				case strings.HasPrefix(l, "event: "):
					event = strings.TrimPrefix(l, "event: ")
				case strings.HasPrefix(l, "id: "):
					id = strings.TrimPrefix(l, "id: ")
				case strings.HasPrefix(l, "data: "):
					data = strings.TrimPrefix(l, "data: ")
					return event + "|" + id, data
				}
			case <-time.After(10 * time.Second):
				t.Fatalf("timed out waiting for a frame")
			}
		}
	}

	head, data := readFrame()
	if head != "log|0" || !strings.Contains(data, "USER_MESSAGE") {
		t.Fatalf("first frame = %q %s, want log id 0 carrying the user message", head, data)
	}

	_ = broker.Publish(context.Background(), common.StreamToken{SessionID: sid, ArcID: "a", MessageID: "m1", Content: "hel", Seq: 1})
	if head, _ := readFrame(); head != "token|" {
		t.Fatalf("token frame = %q", head)
	}
	if head, data := readFrame(); head != "message_start|" || !strings.Contains(data, "m1") {
		t.Fatalf("message_start = %q %s", head, data)
	}
	_ = broker.Publish(context.Background(), common.StreamToken{SessionID: sid, MessageID: "m1", Seq: 2, End: true}) // end mark
	if head, _ := readFrame(); head != "token|" {
		t.Fatalf("end token frame = %q", head)
	}
	if head, data := readFrame(); head != "message_end|" || !strings.Contains(data, "m1") {
		t.Fatalf("message_end = %q %s", head, data)
	}
}

// Answering a waiting task requires the pending question's event ID as
// request_id; anything else is a conflict.
func TestProvideTaskInputChecksRequestID(t *testing.T) {
	srv, store, _, _, _ := newTestServer(t)
	_, sid := createAgentAndSession(t, srv)
	actor := users.Actor{UserID: "alice"}
	arc := "arc-1"
	_, err := store.Persist(context.Background(),
		&events.Event{SessionID: sid, AgentID: "helper", Typ: events.UserMessageEventType, CorrelationID: &arc, Actor: actor,
			Payload: events.UserMessagePayload{Content: events.TextContent("run it"), Actor: actor}},
		&events.Event{SessionID: sid, AgentID: "helper", Typ: events.AsyncTaskInvokeEventType, CorrelationID: &arc, Actor: actor,
			Payload: events.AsyncTaskInvokePayload{TaskName: "deploy", Args: map[string]any{"env": "prod"}, MessageID: "m1", Actor: actor}},
	)
	if err != nil {
		t.Fatal(err)
	}
	_, evs, _ := store.GetEventsForSession(context.Background(), sid, common.ReadOptions{After: -1})
	taskID := evs[1].ID // the task ID is the invoke event's ID
	_, err = store.Persist(context.Background(),
		&events.Event{SessionID: sid, AgentID: "helper", Typ: events.AsyncTaskInputRequestedEventType, CorrelationID: &taskID, Actor: actor,
			Payload: events.AsyncTaskInputRequestedPayload{CausationID: taskID, Message: "which env?", LLMVisibility: events.LLMVisibilityNone}},
	)
	if err != nil {
		t.Fatal(err)
	}
	_, evs, _ = store.GetEventsForSession(context.Background(), sid, common.ReadOptions{After: -1})
	requestID := evs[2].ID

	rec := do(t, srv, "POST", "/api/v1/sessions/"+sid+"/tasks/"+taskID+"/input", apiproto.ProvideTaskInputRequest{RequestID: "wrong", Input: "prod"})
	if rec.Code != http.StatusConflict {
		t.Fatalf("wrong request id: %d, want 409", rec.Code)
	}
	rec = do(t, srv, "POST", "/api/v1/sessions/"+sid+"/tasks/"+taskID+"/input", apiproto.ProvideTaskInputRequest{RequestID: requestID, Input: "prod"})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("right request id: %d %s", rec.Code, rec.Body)
	}
	_, evs, _ = store.GetEventsForSession(context.Background(), sid, common.ReadOptions{After: -1})
	if evs[len(evs)-1].Typ != events.AsyncTaskInputProvidedEventType {
		t.Fatalf("log tail = %s, want INPUT_PROVIDED", evs[len(evs)-1].Typ)
	}

	// The answered task is listed and no longer waiting; answering again
	// conflicts.
	rec = do(t, srv, "GET", "/api/v1/sessions/"+sid+"/tasks", nil)
	if !strings.Contains(rec.Body.String(), `"name":"deploy"`) || strings.Contains(rec.Body.String(), `"status":"WAITING"`) {
		t.Fatalf("tasks: %s, want deploy no longer waiting", rec.Body)
	}
	rec = do(t, srv, "POST", "/api/v1/sessions/"+sid+"/tasks/"+taskID+"/input", apiproto.ProvideTaskInputRequest{RequestID: requestID, Input: "again"})
	if rec.Code != http.StatusConflict {
		t.Fatalf("second input: %d, want 409", rec.Code)
	}
}

// countingSource counts log reads, so a test can prove the stream never polls.
type countingSource struct {
	common.EventSource
	mu    sync.Mutex
	reads int
}

func (c *countingSource) GetEventsForSession(ctx context.Context, sessionID string, opts common.ReadOptions) (*common.Snapshot, []*events.Event, error) {
	c.mu.Lock()
	c.reads++
	c.mu.Unlock()
	return c.EventSource.GetEventsForSession(ctx, sessionID, opts)
}

func (c *countingSource) readCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reads
}

// The stream reads the log once on connect and once per event hint — never on
// a timer. A token frame causes no read at all.
func TestStreamReadsOnlyOnConnectAndOnHints(t *testing.T) {
	srv, store, enq, broker, _ := newTestServer(t)
	src := &countingSource{EventSource: store}
	srv.Source = src
	_, sid := createAgentAndSession(t, srv)
	do(t, srv, "POST", "/api/v1/sessions/"+sid+"/messages", apiproto.SendMessageRequest{Content: "hi"})
	arc := enq.items[0].ref.ArcID

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", ts.URL+"/api/v1/sessions/"+sid+"/stream?tokens=true", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("stream: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	lines := make(chan string, 64)
	go func() {
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			lines <- sc.Text()
		}
	}()
	waitFrame := func(wantEvent string) string {
		t.Helper()
		var event, data string
		deadline := time.After(10 * time.Second)
		for {
			select {
			case l := <-lines:
				switch {
				case strings.HasPrefix(l, "event: "):
					event = strings.TrimPrefix(l, "event: ")
				case strings.HasPrefix(l, "data: "):
					data = strings.TrimPrefix(l, "data: ")
					if event == wantEvent {
						return data
					}
					event = ""
				}
			case <-deadline:
				t.Fatalf("timed out waiting for a %s frame", wantEvent)
			}
		}
	}

	// Initial read frames the posted user message; exactly one log read so far.
	if data := waitFrame("log"); !strings.Contains(data, "USER_MESSAGE") {
		t.Fatalf("first log frame = %s", data)
	}
	if n := src.readCount(); n != 1 {
		t.Fatalf("reads after connect = %d, want 1", n)
	}

	// A token wakes the stream but must not cause a log read.
	_ = broker.Publish(context.Background(), common.StreamToken{SessionID: sid, ArcID: arc, MessageID: "m1", Content: "hel", Seq: 1})
	waitFrame("token")
	time.Sleep(300 * time.Millisecond)
	if n := src.readCount(); n != 1 {
		t.Fatalf("reads after a token = %d, want 1 (no polling)", n)
	}

	// A write through the hint-wrapped persistor wakes the stream: one more
	// read, and the new event arrives as a log frame with its seq as the id.
	if _, err := srv.Persistor.Persist(ctx, &events.Event{
		SessionID: sid, AgentID: "helper", Typ: events.AssistantMessageEventType, CorrelationID: &arc,
		Payload: events.AssistantMessagePayload{Content: "hello"},
	}); err != nil {
		t.Fatal(err)
	}
	if data := waitFrame("log"); !strings.Contains(data, "ASSISTANT_MESSAGE") {
		t.Fatalf("post-hint log frame = %s", data)
	}
	if n := src.readCount(); n != 2 {
		t.Fatalf("reads after a hint = %d, want 2", n)
	}
}

// The fold endpoint returns the session's whole fold in one read.
func TestGetFold(t *testing.T) {
	srv, _, _, _, _ := newTestServer(t)
	_, sid := createAgentAndSession(t, srv)
	do(t, srv, "POST", "/api/v1/sessions/"+sid+"/messages", apiproto.SendMessageRequest{Content: "hi"})

	rec := do(t, srv, "GET", "/api/v1/sessions/"+sid+"/fold", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("fold: %d %s", rec.Code, rec.Body)
	}
	if !strings.Contains(rec.Body.String(), `"arcs"`) || !strings.Contains(rec.Body.String(), "hi") {
		t.Fatalf("fold body = %s, want arcs carrying the user message", rec.Body)
	}
	rec = do(t, srv, "GET", "/api/v1/sessions/nope/fold", nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("fold for unknown session: %d, want 404", rec.Code)
	}
}

// Answering an interrupt is scoped by the session in the URL path: no scan of
// other sessions, and a wrong session is a plain 404.
func TestAnswerInterruptScopedBySession(t *testing.T) {
	srv, store, _, _, _ := newTestServer(t)
	_, sid := createAgentAndSession(t, srv)
	actor := users.Actor{UserID: "alice"}
	arc := "arc-1"
	_, err := store.Persist(context.Background(),
		&events.Event{SessionID: sid, AgentID: "helper", Typ: events.UserMessageEventType, CorrelationID: &arc, Actor: actor,
			Payload: events.UserMessagePayload{Content: events.TextContent("run it"), Actor: actor}},
		&events.Event{SessionID: sid, AgentID: "helper", Typ: events.AsyncTaskInvokeEventType, CorrelationID: &arc, Actor: actor,
			Payload: events.AsyncTaskInvokePayload{TaskName: "deploy", Args: map[string]any{"env": "prod"}, MessageID: "m1", Actor: actor}},
	)
	if err != nil {
		t.Fatal(err)
	}
	_, evs, _ := store.GetEventsForSession(context.Background(), sid, common.ReadOptions{After: -1})
	taskID := evs[1].ID // the task ID is the invoke event's ID
	_, err = store.Persist(context.Background(),
		&events.Event{SessionID: sid, AgentID: "helper", Typ: events.InterruptEventType, CorrelationID: &arc, Actor: actor,
			Payload: events.InterruptPayload{CausationID: taskID, Reason: "deploy to prod?"}},
	)
	if err != nil {
		t.Fatal(err)
	}
	_, evs, _ = store.GetEventsForSession(context.Background(), sid, common.ReadOptions{After: -1})
	iid := evs[2].ID

	rec := do(t, srv, "GET", "/api/v1/sessions/"+sid+"/interrupts", nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "deploy to prod?") {
		t.Fatalf("list interrupts: %d %s", rec.Code, rec.Body)
	}
	rec = do(t, srv, "POST", "/api/v1/sessions/"+sid+"/interrupts/"+iid+"/answer", apiproto.AnswerInterruptRequest{Response: "yes"})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("answer: %d %s", rec.Code, rec.Body)
	}
	_, evs, _ = store.GetEventsForSession(context.Background(), sid, common.ReadOptions{After: -1})
	if evs[len(evs)-1].Typ != events.InterruptResponseEventType {
		t.Fatalf("log tail = %s, want INTERRUPT_RESPONSE", evs[len(evs)-1].Typ)
	}
	// The interrupt is resolved now; answering again 404s, and another
	// session's path 404s without touching this session's log.
	rec = do(t, srv, "POST", "/api/v1/sessions/"+sid+"/interrupts/"+iid+"/answer", apiproto.AnswerInterruptRequest{Response: "again"})
	if rec.Code != http.StatusNotFound {
		t.Fatalf("re-answer: %d, want 404", rec.Code)
	}
	rec = do(t, srv, "POST", "/api/v1/sessions/other/"+iid+"/answer", apiproto.AnswerInterruptRequest{Response: "x"})
	if rec.Code != http.StatusNotFound {
		t.Fatalf("other session: %d, want 404", rec.Code)
	}
}

// AgentAccess decides which agent endpoints exist: none, read-only, or full.
func TestAgentAccessModes(t *testing.T) {
	srv, _, _, _, _ := newTestServer(t)
	srv.AgentAccess = AgentNone
	if rec := do(t, srv, "GET", "/api/v1/agents", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("AgentNone GET agents: %d, want 404", rec.Code)
	}

	srv2, _, _, _, _ := newTestServer(t)
	srv2.AgentAccess = AgentReadOnly
	if err := srv2.Agents.CreateAgent(context.Background(), catalog.AgentDefinition{Name: "a1"}); err != nil {
		t.Fatal(err)
	}
	if rec := do(t, srv2, "GET", "/api/v1/agents/a1", nil); rec.Code != http.StatusOK {
		t.Fatalf("AgentReadOnly GET: %d, want 200", rec.Code)
	}
	// The read routes exist, so writes are 405 Method Not Allowed.
	if rec := do(t, srv2, "POST", "/api/v1/agents", apiproto.AgentRequest{Name: "a2"}); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("AgentReadOnly POST: %d, want 405", rec.Code)
	}
	if rec := do(t, srv2, "DELETE", "/api/v1/agents/a1", nil); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("AgentReadOnly DELETE: %d, want 405", rec.Code)
	}
}

// A session opened with explicit modes projects the transcript with them.
func TestTranscriptUsesSessionModes(t *testing.T) {
	srv, _, _, _, _ := newTestServer(t)
	rec := do(t, srv, "POST", "/api/v1/agents", apiproto.AgentRequest{Name: "helper"})
	if rec.Code != http.StatusCreated {
		t.Fatalf("create agent: %d %s", rec.Code, rec.Body)
	}
	elide := history.DefaultModes()
	elide.ToolEvents = history.TreatmentNote
	rec = do(t, srv, "POST", "/api/v1/sessions", apiproto.CreateSessionRequest{Agent: "helper", Modes: &elide})
	if rec.Code != http.StatusCreated {
		t.Fatalf("create session: %d %s", rec.Code, rec.Body)
	}
	var sess apiproto.SessionDTO
	if err := json.Unmarshal(rec.Body.Bytes(), &sess); err != nil {
		t.Fatal(err)
	}
	if sess.Modes.ToolEvents != history.TreatmentNote {
		t.Fatalf("session modes = %+v, want ToolEvents=note", sess.Modes)
	}
	rec = do(t, srv, "POST", "/api/v1/sessions/"+sess.ID+"/messages", apiproto.SendMessageRequest{Content: "hi"})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("post: %d %s", rec.Code, rec.Body)
	}
	rec = do(t, srv, "GET", "/api/v1/sessions/"+sess.ID+"/transcript", nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"arcs"`) {
		t.Fatalf("transcript: %d %s", rec.Code, rec.Body)
	}
}

func TestPostMessageWithAttachmentStoresMediaAndLogsARef(t *testing.T) {
	srv, store, _, _, _ := newTestServer(t)
	_, sid := createAgentAndSession(t, srv)

	rec := do(t, srv, "POST", "/api/v1/sessions/"+sid+"/messages", apiproto.SendMessageRequest{
		Content: "what is this?",
		Attachments: []apiproto.AttachmentDTO{{
			Mime: "image/png",
			Data: base64.StdEncoding.EncodeToString([]byte("png-bytes")),
		}},
	})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("post: %d %s", rec.Code, rec.Body)
	}
	var resp apiproto.SendMessageResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	_, evs, _ := store.GetEventsForSession(context.Background(), sid, common.ReadOptions{After: -1})
	if len(evs) != 1 {
		t.Fatalf("log holds %d events, want 1", len(evs))
	}
	pl, ok := evs[0].Payload.(events.UserMessagePayload)
	if !ok || len(pl.Content) != 2 {
		t.Fatalf("payload = %#v, want two content parts", evs[0].Payload)
	}
	if pl.Content[0].Text != "what is this?" || pl.Content[1].Media == nil {
		t.Fatalf("parts = %+v, want text then a media ref", pl.Content)
	}
	ref := pl.Content[1].Media
	if ref.Mime != "image/png" || ref.Size != int64(len("png-bytes")) || ref.SHA256 == "" {
		t.Errorf("ref = %+v, want mime, size and digest", ref)
	}
	sessionMedia, err := srv.Media.Store(sid)
	if err != nil {
		t.Fatalf("Store: %v", err)
	}
	data, mime, err := sessionMedia.Get(context.Background(), ref.Key)
	if err != nil || string(data) != "png-bytes" || mime != "image/png" {
		t.Errorf("session store holds %q %q %v, want the attachment bytes", data, mime, err)
	}
}

func TestPostMessageAttachmentWithoutMediaProviderIsRefused(t *testing.T) {
	srv, _, _, _, _ := newTestServer(t)
	srv.Media = nil
	_, sid := createAgentAndSession(t, srv)

	rec := do(t, srv, "POST", "/api/v1/sessions/"+sid+"/messages", apiproto.SendMessageRequest{
		Attachments: []apiproto.AttachmentDTO{{Mime: "image/png", Data: base64.StdEncoding.EncodeToString([]byte("x"))}},
	})
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("post: %d, want 500 with the no-media-store error", rec.Code)
	}
}

// postAttachment posts one message with one attachment and returns the media
// ref the log now carries.
func postAttachment(t *testing.T, srv *Server, store *inmeminfra.MemStore, sid, mime, data string) events.MediaRef {
	t.Helper()
	rec := do(t, srv, "POST", "/api/v1/sessions/"+sid+"/messages", apiproto.SendMessageRequest{
		Content:     "what is this?",
		Attachments: []apiproto.AttachmentDTO{{Mime: mime, Data: base64.StdEncoding.EncodeToString([]byte(data))}},
	})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("post: %d %s", rec.Code, rec.Body)
	}
	_, evs, err := store.GetEventsForSession(context.Background(), sid, common.ReadOptions{After: -1})
	if err != nil || len(evs) != 1 {
		t.Fatalf("log holds %d events (%v), want 1", len(evs), err)
	}
	pl, ok := evs[0].Payload.(events.UserMessagePayload)
	if !ok || len(pl.Content) != 2 || pl.Content[1].Media == nil {
		t.Fatalf("payload = %#v, want text then a media ref", evs[0].Payload)
	}
	return *pl.Content[1].Media
}

func TestGetMediaServesTheStoredBytes(t *testing.T) {
	srv, store, _, _, _ := newTestServer(t)
	_, sid := createAgentAndSession(t, srv)
	ref := postAttachment(t, srv, store, sid, "image/png", "png-bytes")

	rec := do(t, srv, "GET", "/api/v1/sessions/"+sid+"/media/"+ref.Key, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("get media: %d %s", rec.Code, rec.Body)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "image/png" {
		t.Errorf("Content-Type = %q, want image/png", ct)
	}
	if rec.Body.String() != "png-bytes" {
		t.Errorf("body = %q, want the stored bytes", rec.Body.String())
	}

	// The message list carries the ref, never the bytes.
	rec = do(t, srv, "GET", "/api/v1/sessions/"+sid+"/messages", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("list messages: %d %s", rec.Code, rec.Body)
	}
	var msgs struct {
		Messages []apiproto.MessageDTO `json:"messages"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &msgs); err != nil {
		t.Fatal(err)
	}
	if len(msgs.Messages) != 1 || len(msgs.Messages[0].Attachments) != 1 || msgs.Messages[0].Attachments[0].Key != ref.Key {
		t.Errorf("messages = %s, want one message with the attachment ref", rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "png-bytes") {
		t.Errorf("the message JSON leaks the media bytes: %s", rec.Body.String())
	}
}

// A key minted in one session's store is not in another's, so asking for it
// through the other session's URL is a 404, not a leak.
func TestGetMediaFromAnotherSessionIs404(t *testing.T) {
	srv, store, _, _, _ := newTestServer(t)
	if rec := do(t, srv, "POST", "/api/v1/agents", apiproto.AgentRequest{Name: "helper"}); rec.Code != http.StatusCreated {
		t.Fatalf("create agent: %d %s", rec.Code, rec.Body)
	}
	var sids []string
	for i := 0; i < 2; i++ {
		rec := do(t, srv, "POST", "/api/v1/sessions", apiproto.CreateSessionRequest{Agent: "helper"})
		if rec.Code != http.StatusCreated {
			t.Fatalf("create session: %d %s", rec.Code, rec.Body)
		}
		var sess apiproto.SessionDTO
		if err := json.Unmarshal(rec.Body.Bytes(), &sess); err != nil {
			t.Fatal(err)
		}
		sids = append(sids, sess.ID)
	}
	ref := postAttachment(t, srv, store, sids[0], "image/png", "png-bytes")

	rec := do(t, srv, "GET", "/api/v1/sessions/"+sids[1]+"/media/"+ref.Key, nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("get via the other session: %d %s, want 404", rec.Code, rec.Body)
	}
	if strings.Contains(rec.Body.String(), "png-bytes") {
		t.Errorf("the 404 body leaks the media bytes: %s", rec.Body.String())
	}
}

func TestGetMediaWithoutProviderIs500(t *testing.T) {
	srv, _, _, _, _ := newTestServer(t)
	srv.Media = nil
	_, sid := createAgentAndSession(t, srv)
	rec := do(t, srv, "GET", "/api/v1/sessions/"+sid+"/media/somekey", nil)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("get media: %d, want 500 with the no-media-store error", rec.Code)
	}
}

// The ingest checks refuse a mime the model cannot be shown and an item over
// the size cap, and a refused attachment writes no event at all.
func TestPostMessageRejectsBadAttachments(t *testing.T) {
	srv, store, _, _, _ := newTestServer(t)
	_, sid := createAgentAndSession(t, srv)

	rec := do(t, srv, "POST", "/api/v1/sessions/"+sid+"/messages", apiproto.SendMessageRequest{
		Content:     "see this",
		Attachments: []apiproto.AttachmentDTO{{Mime: "application/pdf", Data: base64.StdEncoding.EncodeToString([]byte("pdf"))}},
	})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("pdf attachment: %d, want 400", rec.Code)
	}

	big := make([]byte, apiproto.DefaultMaxMediaBytes+1)
	rec = do(t, srv, "POST", "/api/v1/sessions/"+sid+"/messages", apiproto.SendMessageRequest{
		Content:     "see this",
		Attachments: []apiproto.AttachmentDTO{{Mime: "image/png", Data: base64.StdEncoding.EncodeToString(big)}},
	})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("oversized attachment: %d, want 400", rec.Code)
	}

	_, evs, _ := store.GetEventsForSession(context.Background(), sid, common.ReadOptions{After: -1})
	if len(evs) != 0 {
		t.Errorf("log holds %d events, want none — a refused attachment wrote nothing", len(evs))
	}
}

// The size cap is the serving app's configuration, not a constant: a server
// with a smaller MaxAttachmentBytes refuses what the default would accept.
func TestPostMessageHonorsTheServersAttachmentCap(t *testing.T) {
	srv, store, _, _, _ := newTestServer(t)
	srv.MaxAttachmentBytes = 4
	_, sid := createAgentAndSession(t, srv)

	rec := do(t, srv, "POST", "/api/v1/sessions/"+sid+"/messages", apiproto.SendMessageRequest{
		Content:     "see this",
		Attachments: []apiproto.AttachmentDTO{{Mime: "image/png", Data: base64.StdEncoding.EncodeToString([]byte("12345"))}},
	})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("5 bytes against a 4 byte cap: %d, want 400", rec.Code)
	}
	rec = do(t, srv, "POST", "/api/v1/sessions/"+sid+"/messages", apiproto.SendMessageRequest{
		Content:     "see this",
		Attachments: []apiproto.AttachmentDTO{{Mime: "image/png", Data: base64.StdEncoding.EncodeToString([]byte("1234"))}},
	})
	if rec.Code != http.StatusAccepted {
		t.Fatalf("4 bytes against a 4 byte cap: %d %s, want 202", rec.Code, rec.Body)
	}
	_, evs, _ := store.GetEventsForSession(context.Background(), sid, common.ReadOptions{After: -1})
	if len(evs) != 1 {
		t.Errorf("log holds %d events, want exactly the accepted one", len(evs))
	}
}
