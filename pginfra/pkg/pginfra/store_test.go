package pginfra

import (
	"context"
	"os"
	"testing"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// The store tests run against a real Postgres when DATABASE_URL names one
// (e.g. postgres://localhost:5432/kharness_test); without it they skip — the
// sandbox and CI-without-services run the in-memory store's tests instead.
func testStore(t *testing.T) *Store {
	t.Helper()
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set")
	}
	ctx := context.Background()
	s, err := New(ctx, dsn)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	if _, err := s.db.ExecContext(ctx, `TRUNCATE kharness_events, kharness_snapshots, kharness_sessions`); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	return s
}

func TestPersistAssignsSeqAtomically(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	actor := users.Actor{UserID: "alice"}

	arc := "arc-1"
	stored, err := s.Persist(ctx, &events.Event{
		SessionID: "s1", AgentID: "a1", Typ: events.UserMessageEventType,
		CorrelationID: &arc, Actor: actor,
		Payload: events.UserMessagePayload{Content: events.TextContent("hi"), Actor: actor},
	})
	if err != nil {
		t.Fatalf("Persist: %v", err)
	}
	if stored[0].Seq != 1 || stored[0].ID == "" {
		t.Fatalf("stored = %+v, want seq 1 and a minted ID", stored[0])
	}

	_, all, err := s.GetEventsForSession(ctx, "s1", common.ReadOptions{After: -1})
	if err != nil {
		t.Fatalf("GetEventsForSession: %v", err)
	}
	if len(all) != 1 || all[0].Typ != events.UserMessageEventType {
		t.Fatalf("read back %d events, want the one user message", len(all))
	}
	if pl, ok := all[0].Payload.(events.UserMessagePayload); !ok || events.PartsText(pl.Content) != "hi" {
		t.Fatalf("payload decoded as %T %+v, want UserMessagePayload hi", all[0].Payload, all[0].Payload)
	}

	// A launch result's external_ref is indexed and readable from the row.
	taskID := "task-1"
	if _, err := s.Persist(ctx, &events.Event{
		SessionID: "s1", AgentID: "a1", Typ: events.AsyncTaskLaunchResultEventType,
		CorrelationID: &taskID, Actor: actor,
		Payload: events.AsyncTaskLaunchResultPayload{
			CausationID: taskID, ExternalRef: "vendor-9", Launched: true,
			LLMVisibility: events.LLMVisibilityNone,
		},
	}); err != nil {
		t.Fatalf("Persist launch result: %v", err)
	}
	var ref string
	if err := s.db.QueryRowContext(ctx,
		`SELECT external_ref FROM kharness_events WHERE session_id='s1' AND type='ASYNC_TASK_LAUNCH_RESULT'`).
		Scan(&ref); err != nil {
		t.Fatalf("external_ref lookup: %v", err)
	}
	if ref != "vendor-9" {
		t.Errorf("external_ref = %q, want vendor-9", ref)
	}
}

// Reads page with ReadOptions.After/Limit as indexed range scans: a tail
// above its high-water mark returns only the new rows, capped at the page.
func TestGetEventsForSessionPagesWithAfterAndLimit(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	actor := users.Actor{UserID: "alice"}
	arc := "arc-1"
	for i := 0; i < 5; i++ {
		if _, err := s.Persist(ctx, &events.Event{
			SessionID: "s1", AgentID: "a", Typ: events.UserMessageEventType, CorrelationID: &arc, Actor: actor,
			Payload: events.UserMessagePayload{Content: events.TextContent("m"), Actor: actor},
		}); err != nil {
			t.Fatal(err)
		}
	}

	_, page, err := s.GetEventsForSession(ctx, "s1", common.ReadOptions{After: 2, Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(page) != 2 || page[0].Seq != 3 || page[1].Seq != 4 {
		t.Fatalf("page = %v, want seqs 3..4", seqsOf(page))
	}
	_, tail, err := s.GetEventsForSession(ctx, "s1", common.ReadOptions{After: 4})
	if err != nil {
		t.Fatal(err)
	}
	if len(tail) != 1 || tail[0].Seq != 5 {
		t.Fatalf("tail = %v, want seq 5 only", seqsOf(tail))
	}
	// After=0 is "from the start", not "above seq 0".
	_, all, err := s.GetEventsForSession(ctx, "s1", common.ReadOptions{After: -1})
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 5 {
		t.Fatalf("whole log = %v, want 5 events", seqsOf(all))
	}
}

func seqsOf(evs []*events.Event) []int {
	out := make([]int, len(evs))
	for i, ev := range evs {
		out[i] = ev.Seq
	}
	return out
}
