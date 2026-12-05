package common

import (
	"context"
	"errors"
	"testing"
	"time"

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
	store := NewMemStore()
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

func TestMemEventHintsRouteBySession(t *testing.T) {
	hints := NewMemEventHints()
	ctx := context.Background()
	chA, cancelA, err := hints.Subscribe(ctx, "s-a")
	if err != nil {
		t.Fatal(err)
	}
	defer cancelA()
	chB, cancelB, err := hints.Subscribe(ctx, "s-b")
	if err != nil {
		t.Fatal(err)
	}
	defer cancelB()

	if err := hints.Publish(ctx, EventHint{SessionID: "s-a", LastSeq: 4}); err != nil {
		t.Fatal(err)
	}
	select {
	case h := <-chA:
		if h.LastSeq != 4 {
			t.Fatalf("A got %+v", h)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("A got no hint")
	}
	select {
	case h := <-chB:
		t.Fatalf("B got a cross-session hint %+v", h)
	default:
	}
}

func TestBrokerTokenSinkPublishesThroughTheBroker(t *testing.T) {
	broker := NewMemTokenBroker()
	ctx := context.Background()
	ch, cancel, err := broker.Subscribe(ctx, "s1")
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()

	sink := BrokerTokenSink(broker)
	sink.Consume(ctx, StreamToken{SessionID: "s1", MessageID: "m1", Content: "hi", Seq: 1})
	select {
	case tok := <-ch:
		if tok.Content != "hi" || tok.MessageID != "m1" {
			t.Fatalf("got %+v", tok)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no token arrived")
	}
}

func TestMemStorePagesWithAfterAndLimit(t *testing.T) {
	store := NewMemStore()
	ctx := context.Background()
	for i := 0; i < 5; i++ {
		if _, err := store.Persist(ctx, &events.Event{SessionID: "s1", AgentID: "a", Typ: events.UserMessageEventType}); err != nil {
			t.Fatal(err)
		}
	}
	_, evs, err := store.GetEventsForSession(ctx, "s1", ReadOptions{After: 2, Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 2 || evs[0].Seq != 3 || evs[1].Seq != 4 {
		t.Fatalf("page = %v seqs, want seq 3..4", seqOf(evs))
	}
	_, evs, err = store.GetEventsForSession(ctx, "s1", ReadOptions{After: 4})
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1 || evs[0].Seq != 5 {
		t.Fatalf("tail = %v seqs, want seq 5", seqOf(evs))
	}
}

func seqOf(evs []*events.Event) []int {
	out := make([]int, len(evs))
	for i, ev := range evs {
		out[i] = ev.Seq
	}
	return out
}
