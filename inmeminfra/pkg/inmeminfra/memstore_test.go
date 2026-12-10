package inmeminfra

import (
	"context"
	"testing"

	"fillbrunn.ai/kube-agent/proto/pkg/events"
)

func TestMemStoreSeqContinuesAboveSeededMax(t *testing.T) {
	store := NewMemStore()
	ctx := context.Background()

	first, err := store.Persist(ctx, &events.Event{SessionID: "s", Typ: events.UserMessageEventType})
	if err != nil {
		t.Fatalf("Persist: %v", err)
	}
	if first[0].Seq != 0 {
		t.Fatalf("first event seq = %d, want 0", first[0].Seq)
	}

	// Seed the log with an event whose seq is far above the counter, as a
	// log replayed from disk would carry.
	store.mu.Lock()
	store.logs["s"] = append(store.logs["s"], &events.Event{SessionID: "s", ID: "seeded", Seq: 41, Typ: events.UserMessageEventType})
	store.mu.Unlock()

	second, err := store.Persist(ctx, &events.Event{SessionID: "s", Typ: events.AssistantMessageEventType})
	if err != nil {
		t.Fatalf("Persist: %v", err)
	}
	if second[0].Seq != 42 {
		t.Errorf("second event seq = %d, want 42 (seeded max 41 + 1), not the length counter", second[0].Seq)
	}
}
