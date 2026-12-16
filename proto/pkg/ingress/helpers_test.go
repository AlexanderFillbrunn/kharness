package ingress_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

const (
	testSessionID = "session"
	testArcID     = "arc-1"
	testAgentID   = "test-agent"
)

func typesOf(stored []*events.Event) string {
	names := make([]string, 0, len(stored))
	for _, ev := range stored {
		names = append(names, string(ev.Typ))
	}
	return strings.Join(names, ", ")
}

// logStore is a persistor that is also readable, which is what the inbound
// half needs: it writes a report and then reads the session back to validate
// and work it.
type logStore struct {
	mu     sync.Mutex
	events []*events.Event
	next   int
}

func (s *logStore) Persist(_ context.Context, evs ...*events.Event) ([]*events.Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	stored := make([]*events.Event, 0, len(evs))
	for _, ev := range evs {
		one := *ev
		one.Seq = s.next
		if one.ID == "" {
			one.ID = "ev-" + string(rune('a'+s.next))
		}
		if one.Timestamp.IsZero() {
			one.Timestamp = time.Unix(int64(s.next), 0)
		}
		s.next++
		s.events = append(s.events, &one)
		stored = append(stored, &one)
	}
	return stored, nil
}

// SaveSnapshot accepts and drops the fold; these tests do not read through
// snapshots.
func (s *logStore) SaveSnapshot(_ context.Context, _ string, _ *history.History) error {
	return nil
}

// GetEventsForSession returns the whole log, the way a store that holds many
// sessions returns one session's slice.
func (s *logStore) GetEventsForSession(_ context.Context, sessionID string, _ common.ReadOptions) (*common.Snapshot, []*events.Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*events.Event
	for _, ev := range s.events {
		if ev.SessionID == sessionID {
			out = append(out, ev)
		}
	}
	return nil, out, nil
}

// GetEventsForArc applies the projection's cutoff the way the real store does:
// everything up to the arc's own opening event, plus everything correlated to
// it or to a task afterwards.
func (s *logStore) GetEventsForArc(_ context.Context, ref common.ArcRef, _ common.ReadOptions) (*common.Snapshot, []*events.Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var mine []*events.Event
	for _, ev := range s.events {
		if ev.SessionID == ref.SessionID {
			mine = append(mine, ev)
		}
	}
	selected, err := common.SelectArcEvents(mine, ref, nil)
	if err != nil {
		return nil, nil, err
	}
	return nil, selected, nil
}

func (s *logStore) Cancelled(_ context.Context, ref common.ArcRef) (*events.Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, ev := range s.events {
		if ev.Typ == events.CancelEventType && ev.CorrelationID != nil && *ev.CorrelationID == ref.ArcID {
			return ev, nil
		}
	}
	return nil, nil
}

func (s *logStore) CancelledTask(_ context.Context, _, taskID string) (*events.Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, ev := range s.events {
		if ev.Typ == events.CancelEventType && ev.CorrelationID != nil && *ev.CorrelationID == taskID {
			return ev, nil
		}
	}
	return nil, nil
}

// common.TaskState scans the in-memory log, the way a store scans its file.
func (s *logStore) TaskState(_ context.Context, sessionID, taskID string) (*common.TaskState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return common.TaskStateOf(sessionID, taskID, s.events), nil
}

func (s *logStore) types() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return typesOf(s.events)
}

// recordingEnqueuer is the work queue the report path hands arcs to: it records
// them, and works them through the worker when the test wants that.
type recordingEnqueuer struct {
	mu       sync.Mutex
	enqueued []common.ArcRef
	seqs     []int
	work     func(ctx context.Context, ref common.ArcRef, agentID string, triggerSeq int)
}

func (e *recordingEnqueuer) Enqueue(ctx context.Context, ref common.ArcRef, agentID string, triggerSeq int) error {
	e.mu.Lock()
	e.enqueued = append(e.enqueued, ref)
	e.seqs = append(e.seqs, triggerSeq)
	work := e.work
	e.mu.Unlock()
	if work != nil {
		work(ctx, ref, agentID, triggerSeq)
	}
	return nil
}

func (e *recordingEnqueuer) refs() []common.ArcRef {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]common.ArcRef(nil), e.enqueued...)
}

// taskRegistry declares the one kind of task the fixtures run, with a
// coalescible AsMessage class and a None class.
func taskRegistry(t *testing.T) *common.TaskSetBuilder {
	t.Helper()
	registry := common.NewTaskSetBuilder()
	err := registry.RegisterTask(common.TaskMetadata{Name: "auditor"},
		common.WithNotificationClasses(map[string]common.NotificationClass{
			"progress": {Visibility: events.LLMVisibilityAsMessage, GroupWindow: time.Hour},
			"detail":   {Visibility: events.LLMVisibilityNone},
		}))
	if err != nil {
		t.Fatalf("RegisterTask: %v", err)
	}
	return registry
}

// runningTaskStore is a log holding one arc that started a task and answered
// without waiting for it, which is where every report arrives.
func runningTaskStore(t *testing.T) *logStore {
	t.Helper()
	arc := testArcID
	actor := users.Actor{UserID: "alice", TenantID: "acme"}
	store := &logStore{}
	for _, ev := range []*events.Event{
		{SessionID: testSessionID, AgentID: testAgentID, Typ: events.UserMessageEventType, CorrelationID: &arc, Actor: actor,
			Payload: events.UserMessagePayload{Content: events.TextContent("audit the cluster"), Actor: actor}},
		{SessionID: testSessionID, AgentID: testAgentID, ID: "msg-1", Typ: events.AssistantMessageEventType, CorrelationID: &arc,
			Payload: events.AssistantMessagePayload{ModelID: "gpt-5", Content: "starting the audit"}},
		{SessionID: testSessionID, AgentID: testAgentID, ID: "task-1", Typ: events.AsyncTaskInvokeEventType, CorrelationID: &arc,
			Actor: actor, Payload: events.AsyncTaskInvokePayload{TaskName: "auditor", Actor: actor}},
	} {
		if _, err := store.Persist(context.Background(), ev); err != nil {
			t.Fatalf("persist: %v", err)
		}
	}
	// The arc's opening has to carry the arc's own ID, which the store only
	// assigns to events that arrive without one.
	store.events[0].ID = arc
	return store
}

func taskRef() common.TaskRef {
	return common.TaskRef{SessionID: testSessionID, ID: "task-1"}
}
