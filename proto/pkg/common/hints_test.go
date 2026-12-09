package common

import (
	"context"
	"errors"
	"sync"
	"testing"

	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

type recordingHints struct {
	hints []EventHint
}

func (r *recordingHints) Publish(_ context.Context, h EventHint) error {
	r.hints = append(r.hints, h)
	return nil
}

func (r *recordingHints) Subscribe(context.Context, string) (<-chan EventHint, func(), error) {
	return nil, nil, errors.New("not a subscriber")
}

func TestHintSinkPublishesOneHintPerSessionWithMaxSeq(t *testing.T) {
	rec := &recordingHints{}
	sink := HintSink(rec)
	ctx := context.Background()
	sink.Consume(ctx,
		&events.Event{SessionID: "s1", Seq: 3},
		&events.Event{SessionID: "s2", Seq: 7},
		&events.Event{SessionID: "s1", Seq: 5},
	)
	if len(rec.hints) != 2 {
		t.Fatalf("hints = %+v, want one per session", rec.hints)
	}
	bySession := map[string]int{}
	for _, h := range rec.hints {
		bySession[h.SessionID] = h.LastSeq
	}
	if bySession["s1"] != 5 || bySession["s2"] != 7 {
		t.Fatalf("hints = %+v, want s1->5 and s2->7", rec.hints)
	}
}

func TestPublishEventsThenHintSinkWakesOnlyAfterAStoredWrite(t *testing.T) {
	store := newSliceStore()
	rec := &recordingHints{}
	persistor := PublishEvents(store, HintSink(rec))
	ctx := context.Background()

	stored, err := persistor.Persist(ctx, &events.Event{SessionID: "s1", AgentID: "a", Typ: events.UserMessageEventType})
	if err != nil {
		t.Fatal(err)
	}
	if len(rec.hints) != 1 || rec.hints[0].SessionID != "s1" || rec.hints[0].LastSeq != stored[0].Seq {
		t.Fatalf("after a stored write hints = %+v, want one hint at seq %d", rec.hints, stored[0].Seq)
	}

	// A write the store refuses publishes nothing.
	failing := PublishEvents(failingPersistor{}, HintSink(rec))
	before := len(rec.hints)
	if _, err := failing.Persist(ctx, &events.Event{SessionID: "s1", AgentID: "a", Typ: events.UserMessageEventType}); err == nil {
		t.Fatal("expected the failing persistor to fail")
	}
	if len(rec.hints) != before {
		t.Fatalf("a refused write published hints %+v", rec.hints[before:])
	}
}

type failingPersistor struct{}

func (failingPersistor) Persist(context.Context, ...*events.Event) ([]*events.Event, error) {
	return nil, errors.New("store down")
}
func (failingPersistor) SaveSnapshot(context.Context, string, *history.History) error { return nil }

// sliceStore is a minimal in-test EventPersistor plus the one session read:
// events appended in order with the session's next seq, read back whole. The
// real in-memory log store lives in the inmeminfra module; proto's tests only
// need this much.
type sliceStore struct {
	mu   sync.Mutex
	logs map[string][]*events.Event
}

func newSliceStore() *sliceStore {
	return &sliceStore{logs: map[string][]*events.Event{}}
}

func (s *sliceStore) Persist(_ context.Context, evs ...*events.Event) ([]*events.Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*events.Event, 0, len(evs))
	for _, ev := range evs {
		cp := *ev
		cp.Seq = len(s.logs[ev.SessionID]) + 1
		s.logs[ev.SessionID] = append(s.logs[ev.SessionID], &cp)
		out = append(out, &cp)
	}
	return out, nil
}

func (s *sliceStore) SaveSnapshot(context.Context, string, *history.History) error { return nil }

func (s *sliceStore) GetEventsForSession(_ context.Context, sessionID string, _ ReadOptions) (*Snapshot, []*events.Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return nil, append([]*events.Event(nil), s.logs[sessionID]...), nil
}
