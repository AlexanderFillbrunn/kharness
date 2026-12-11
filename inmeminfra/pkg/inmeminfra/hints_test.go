package inmeminfra

import (
	"context"
	"testing"
	"time"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
)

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

	if err := hints.Publish(ctx, common.EventHint{SessionID: "s-a", LastSeq: 4}); err != nil {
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

	sink := common.BrokerTokenSink(broker)
	sink.Consume(ctx, common.StreamToken{SessionID: "s1", MessageID: "m1", Content: "hi", Seq: 1})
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
	_, evs, err := store.GetEventsForSession(ctx, "s1", common.ReadOptions{After: 2, Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 2 || evs[0].Seq != 3 || evs[1].Seq != 4 {
		t.Fatalf("page = %v seqs, want seq 3..4", seqOf(evs))
	}
	_, evs, err = store.GetEventsForSession(ctx, "s1", common.ReadOptions{After: 3})
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1 || evs[0].Seq != 4 {
		t.Fatalf("tail = %v seqs, want seq 4", seqOf(evs))
	}
}

func seqOf(evs []*events.Event) []int {
	out := make([]int, len(evs))
	for i, ev := range evs {
		out[i] = ev.Seq
	}
	return out
}
