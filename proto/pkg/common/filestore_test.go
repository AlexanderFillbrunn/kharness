package common

import (
	"context"
	"encoding/json"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func fsOpenTemp(t *testing.T) *FileStore {
	t.Helper()
	store, err := OpenFile(filepath.Join(t.TempDir(), "log.jsonl"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { store.Close() })
	return store
}

// fsUserMessage opens an arc. It arrives named and timed, as everything written
// through common.MintIdentity does.
func fsUserMessage(arcID, content string) *events.Event {
	actor := users.Actor{UserID: "dev", TenantID: "dev"}
	return &events.Event{
		SessionID:     "session",
		ID:            NewEventID(),
		Timestamp:     time.Now().UTC(),
		Typ:           events.UserMessageEventType,
		CorrelationID: &arcID,
		Actor:         actor,
		Payload:       events.UserMessagePayload{Content: events.TextContent(content), Actor: actor},
	}
}

func fsAssistantMessage(arcID, content string) *events.Event {
	return &events.Event{
		SessionID:     "session",
		ID:            NewEventID(),
		Timestamp:     time.Now().UTC(),
		Typ:           events.AssistantMessageEventType,
		CorrelationID: &arcID,
		Payload:       events.AssistantMessagePayload{ModelID: "gpt-5", Content: content},
	}
}

func FilePersistNumbersFromZero(t *testing.T) {
	store := fsOpenTemp(t)

	writtenFirst, err := store.Persist(context.Background(), fsUserMessage("arc-1", "hello"))
	if err != nil {
		t.Fatalf("Persist: %v", err)
	}
	if first := writtenFirst[0]; first.Seq != 0 {
		t.Errorf("first event is seq %d, want 0", first.Seq)
	}

	writtenSecond, err := store.Persist(context.Background(), fsAssistantMessage("arc-1", "hi"))
	if err != nil {
		t.Fatalf("Persist: %v", err)
	}
	if second := writtenSecond[0]; second.Seq != 1 {
		t.Errorf("second event is seq %d, want 1", second.Seq)
	}
}

// The store assigns the sequence number and nothing else, so an event that
// arrives unnamed or untimed is refused rather than written as it came.
func FilePersistRefusesAnEventWithoutAnIdentity(t *testing.T) {
	store := fsOpenTemp(t)

	unnamed := fsUserMessage("arc-1", "hello")
	unnamed.ID = ""
	if _, err := store.Persist(context.Background(), unnamed); err == nil {
		t.Error("an event with no ID was written")
	}

	untimed := fsUserMessage("arc-1", "hello")
	untimed.Timestamp = time.Time{}
	if _, err := store.Persist(context.Background(), untimed); err == nil {
		t.Error("an event with no timestamp was written")
	}

	stored, err := store.Events(context.Background())
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	if len(stored) != 0 {
		t.Errorf("the log holds %d events, want none", len(stored))
	}
}

// A reopened log carries on where it stopped, or the fold rejects the next
// event for going backwards.
func FileOpenResumesTheSequence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log.jsonl")
	first, err := OpenFile(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	for _, ev := range []*events.Event{fsUserMessage("arc-1", "hello"), fsAssistantMessage("arc-1", "hi")} {
		if _, err := first.Persist(context.Background(), ev); err != nil {
			t.Fatalf("Persist: %v", err)
		}
	}
	first.Close()

	second, err := OpenFile(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer second.Close()

	written, err := second.Persist(context.Background(), fsUserMessage("arc-2", "still there?"))
	if err != nil {
		t.Fatalf("Persist: %v", err)
	}
	next := written[0]
	if next.Seq != 2 {
		t.Errorf("resumed at seq %d, want 2", next.Seq)
	}

	stored, err := second.Events(context.Background())
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	if len(stored) != 3 {
		t.Fatalf("log holds %d events, want 3", len(stored))
	}
	if payload, ok := stored[0].Payload.(events.UserMessagePayload); !ok || events.PartsText(payload.Content) != "hello" {
		t.Errorf("first event decoded as %#v", stored[0].Payload)
	}
}

// ref addresses an arc of the session the fixtures write under.
func fsRef(arcID string) ArcRef {
	return ArcRef{SessionID: "session", ArcID: arcID}
}

// The cutoff is the contract the projection rests on: everything up to the
// arc's own user message, plus everything correlated to it afterwards, and
// nothing else.
func FileGetEventsForArcAppliesTheCutoff(t *testing.T) {
	store := fsOpenTemp(t)
	ctx := context.Background()

	for _, ev := range []*events.Event{
		fsUserMessage("arc-1", "first question"),     // seq 0
		fsAssistantMessage("arc-1", "first answer"),  // seq 1
		fsUserMessage("arc-2", "second question"),    // seq 2
		fsAssistantMessage("arc-2", "second answer"), // seq 3
	} {
		if _, err := store.Persist(ctx, ev); err != nil {
			t.Fatalf("Persist: %v", err)
		}
	}
	// An arc can be added to after a later arc opened, and that record still
	// belongs to it.
	if _, err := store.Persist(ctx, fsAssistantMessage("arc-1", "late addition")); err != nil {
		t.Fatalf("Persist: %v", err)
	}

	_, selected, err := store.GetEventsForArc(ctx, fsRef("arc-1"), ReadOptions{After: -1})
	if err != nil {
		t.Fatalf("GetEventsForArc: %v", err)
	}

	var seqs []int
	for _, ev := range selected {
		seqs = append(seqs, ev.Seq)
	}
	// 0 and 1 are the arc's own; 2 and 3 belong to arc-2 and fall after the
	// cutoff; 4 is correlated to arc-1 however late it arrived.
	want := []int{0, 1, 4}
	if len(seqs) != len(want) {
		t.Fatalf("selected seqs %v, want %v", seqs, want)
	}
	for i := range want {
		if seqs[i] != want[i] {
			t.Fatalf("selected seqs %v, want %v", seqs, want)
		}
	}

	// A later arc sees the earlier one whole, because it is conversation
	// history by then.
	_, selected, err = store.GetEventsForArc(ctx, fsRef("arc-2"), ReadOptions{After: -1})
	if err != nil {
		t.Fatalf("GetEventsForArc: %v", err)
	}
	if len(selected) != 4 {
		t.Errorf("arc-2 selected %d events, want the 3 before it plus its own reply", len(selected))
	}
}

func FileGetEventsForArcRejectsAnUnknownArc(t *testing.T) {
	store := fsOpenTemp(t)
	if _, _, err := store.GetEventsForArc(context.Background(), fsRef("absent"), ReadOptions{After: -1}); err == nil {
		t.Error("an unknown arc was accepted")
	}
}

// An arc is addressed by session as well as by ID, so a ref naming another
// session finds nothing even when the arc ID is one the log holds.
func FileGetEventsForArcIsScopedToItsSession(t *testing.T) {
	store := fsOpenTemp(t)
	ctx := context.Background()
	if _, err := store.Persist(ctx, fsUserMessage("arc-1", "first question")); err != nil {
		t.Fatalf("Persist: %v", err)
	}

	elsewhere := ArcRef{SessionID: "another-session", ArcID: "arc-1"}
	if _, _, err := store.GetEventsForArc(ctx, elsewhere, ReadOptions{After: -1}); err == nil {
		t.Error("an arc was served to a ref naming a different session")
	}
}

// Sessions are kept in a directory of their own, and the first run is the one
// that has to make it.
func FileOpenCreatesTheDirectory(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sessions", "log.jsonl")
	store, err := OpenFile(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer store.Close()

	if _, err := store.Persist(context.Background(), fsUserMessage("arc-1", "hello")); err != nil {
		t.Fatalf("Persist: %v", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Errorf("the log was not written: %v", err)
	}
}

// A log that is not there yet is an empty one, since a session starts by
// writing to it.
func FileOpenToleratesAMissingFile(t *testing.T) {
	store := fsOpenTemp(t)
	stored, err := store.Events(context.Background())
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	if len(stored) != 0 {
		t.Errorf("a fresh log holds %d events", len(stored))
	}
}

// AC7: GetEventsForArc finds a task-opened arc by its opening event — a task
// event carrying AsMessage visibility, not a user message — and returns that
// event, everything before it, and everything correlated to the arc or to a
// task afterwards. Replay folds the arc and RenderChat shows it.
func FileGetEventsForArcFindsATaskOpenedArc(t *testing.T) {
	store := fsOpenTemp(t)
	ctx := context.Background()

	arc1, taskArc, taskID := "arc-1", "arc-task", "task-1"
	actor := users.Actor{UserID: "dev", TenantID: "dev"}
	invoke := &events.Event{
		SessionID: "session", ID: taskID, Timestamp: time.Now().UTC(),
		Typ: events.AsyncTaskInvokeEventType, CorrelationID: &arc1, Actor: actor,
		Payload: events.AsyncTaskInvokePayload{TaskName: "auditor", Actor: actor},
	}
	noise := &events.Event{
		SessionID: "session", ID: "n-1", Timestamp: time.Now().UTC(),
		Typ: events.AsyncTaskEventEventType, CorrelationID: &taskID,
		Payload: events.AsyncTaskEventPayload{
			CausationID: taskID, Class: "detail", Payload: "noise",
			LLMVisibility: events.LLMVisibilityNone},
	}
	ask := &events.Event{
		SessionID: "session", ID: "ask-1", Timestamp: time.Now().UTC(),
		Typ: events.AsyncTaskInputRequestedEventType, CorrelationID: &taskArc, Actor: actor,
		Payload: events.AsyncTaskInputRequestedPayload{
			CausationID: taskID, Message: "which namespace?", LLMVisibility: events.LLMVisibilityAsMessage},
	}
	answer := &events.Event{
		SessionID: "session", ID: "ap-1", Timestamp: time.Now().UTC(),
		Typ: events.AsyncTaskInputProvidedEventType, CorrelationID: &taskArc, Actor: actor,
		Payload: events.AsyncTaskInputProvidedPayload{CausationID: taskID, Message: "kube-system"},
	}

	var stored []*events.Event
	for _, ev := range []*events.Event{
		fsUserMessage(arc1, "audit the cluster"),       // seq 0
		fsAssistantMessage(arc1, "starting the audit"), // seq 1
		invoke, // seq 2
		noise,  // seq 3, correlated to the task
		ask,    // seq 4, opens the task arc
		fsAssistantMessage(taskArc, "looking at it"), // seq 5
		answer,                                   // seq 6, correlated to the task arc
		fsUserMessage("arc-2", "what happened?"), // seq 7, after the cutoff
	} {
		persisted, err := store.Persist(ctx, ev)
		if err != nil {
			t.Fatalf("Persist: %v", err)
		}
		stored = append(stored, persisted[0])
	}

	_, selected, err := store.GetEventsForArc(ctx, fsRef(taskArc), ReadOptions{After: -1})
	if err != nil {
		t.Fatalf("GetEventsForArc: %v", err)
	}
	var seqs []int
	for _, ev := range selected {
		seqs = append(seqs, ev.Seq)
	}
	// Everything up to and including the opening ask, plus what correlates to
	// the arc afterwards; the later user message is not in it.
	want := []int{0, 1, 2, 3, 4, 5, 6}
	if len(seqs) != len(want) {
		t.Fatalf("selected seqs %v, want %v", seqs, want)
	}
	for i := range want {
		if seqs[i] != want[i] {
			t.Fatalf("selected seqs %v, want %v", seqs, want)
		}
	}

	// The origin arc's read includes the task-correlated event, so a run sees
	// the task table the session holds.
	_, selected, err = store.GetEventsForArc(ctx, fsRef(arc1), ReadOptions{After: -1})
	if err != nil {
		t.Fatalf("GetEventsForArc: %v", err)
	}
	if len(selected) != 4 {
		t.Errorf("arc-1 selected %d events, want its own three plus the task's notification", len(selected))
	}

	// Replay folds the task-opened arc, and RenderChat shows it.
	h, err := history.Replay(stored)
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	var opened *history.Arc
	for _, arc := range h.Arcs {
		if arc.ID == taskArc {
			opened = arc
		}
	}
	if opened == nil {
		t.Fatal("replay minted no arc for the ask")
	}
	if opened.OpenedByTask != taskID {
		t.Errorf("arc opened by %q, want task %s", opened.OpenedByTask, taskID)
	}
	if !strings.Contains(events.PartsText(opened.Parts), "asks a question") || !strings.Contains(events.PartsText(opened.Parts), "which namespace?") {
		t.Errorf("arc content = %q, want the task note and the question", events.PartsText(opened.Parts))
	}
	if h.Tasks[taskID] == nil {
		t.Error("the session task table holds no task-1")
	}
	if out := h.RenderChat("session"); !strings.Contains(out, "asks a question") {
		t.Errorf("RenderChat does not show the task-opened arc:\n%s", out)
	}
}

// fsWriteSnapshotLog writes a session whose first arc started a task, then
// opened a second arc, and returns the stored events in write order.
func fsWriteSnapshotLog(t *testing.T, store *FileStore) []*events.Event {
	t.Helper()
	ctx := context.Background()
	arc1, arc2, taskID := "arc-1", "arc-2", "task-1"
	actor := users.Actor{UserID: "dev", TenantID: "dev"}
	invoke := &events.Event{
		SessionID: "session", ID: taskID, Timestamp: time.Now().UTC(),
		Typ: events.AsyncTaskInvokeEventType, CorrelationID: &arc1, Actor: actor,
		Payload: events.AsyncTaskInvokePayload{TaskName: "auditor", Actor: actor},
	}
	noise := &events.Event{
		SessionID: "session", ID: "n-1", Timestamp: time.Now().UTC(),
		Typ: events.AsyncTaskEventEventType, CorrelationID: &taskID,
		Payload: events.AsyncTaskEventPayload{
			CausationID: taskID, Class: "detail", Payload: "noise",
			LLMVisibility: events.LLMVisibilityNone},
	}

	var stored []*events.Event
	for _, ev := range []*events.Event{
		fsUserMessage(arc1, "audit the cluster"),       // seq 0
		fsAssistantMessage(arc1, "starting the audit"), // seq 1
		invoke,                                // seq 2
		noise,                                 // seq 3, correlated to the task
		fsUserMessage(arc2, "what happened?"), // seq 4
	} {
		persisted, err := store.Persist(ctx, ev)
		if err != nil {
			t.Fatalf("Persist: %v", err)
		}
		stored = append(stored, persisted[0])
	}
	return stored
}

func fsFoldThrough(t *testing.T, log []*events.Event, through int) *history.History {
	t.Helper()
	h, err := history.Replay(log[:through+1])
	if err != nil {
		t.Fatalf("replay through %d: %v", through, err)
	}
	return h
}

func fsNormalized(t *testing.T, v any) any {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var out any
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("normalize: %v", err)
	}
	return out
}

func fsSeqsOf(evs []*events.Event) []int {
	var out []int
	for _, ev := range evs {
		out = append(out, ev.Seq)
	}
	return out
}

// A saved snapshot lands in the sidecar file and is returned with only the
// events above its seq; the opted-out read is unchanged.
func FileStoreReadsTheSessionThroughASnapshot(t *testing.T) {
	store := fsOpenTemp(t)
	ctx := context.Background()
	log := fsWriteSnapshotLog(t, store)

	if err := store.SaveSnapshot(ctx, "session", fsFoldThrough(t, log, 2)); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}

	snap, tail, err := store.GetEventsForSession(ctx, "session", ReadOptions{UseSnapshots: true, After: -1})
	if err != nil {
		t.Fatalf("GetEventsForSession: %v", err)
	}
	if snap == nil || snap.Seq() != 2 {
		t.Fatalf("snapshot seq %v, want 2", snap)
	}
	if got, want := fsSeqsOf(tail), []int{3, 4}; !reflect.DeepEqual(got, want) {
		t.Fatalf("tail seqs %v, want %v", got, want)
	}

	resumed, err := FoldEvents(snap, tail)
	if err != nil {
		t.Fatalf("FoldEvents: %v", err)
	}
	_, whole, err := store.GetEventsForSession(ctx, "session", ReadOptions{After: -1})
	if err != nil {
		t.Fatalf("GetEventsForSession whole: %v", err)
	}
	full, err := FoldEvents(nil, whole)
	if err != nil {
		t.Fatalf("FoldEvents full: %v", err)
	}
	if !reflect.DeepEqual(fsNormalized(t, full), fsNormalized(t, resumed)) {
		t.Fatal("the snapshot read folded a different history than the whole log")
	}

	snap2, all, err := store.GetEventsForSession(ctx, "session", ReadOptions{After: -1})
	if err != nil {
		t.Fatalf("GetEventsForSession: %v", err)
	}
	if snap2 != nil || len(all) != 5 {
		t.Fatalf("opted-out read returned snapshot %v and %d events, want nil and 5", snap2, len(all))
	}
}

// The sidecar survives a reopen, the store keeps the newest snapshot, and a
// save beyond the log is refused.
func FileStoreSnapshotSurvivesReopenAndKeepsTheNewest(t *testing.T) {
	path := t.TempDir() + "/log.jsonl"
	store, err := OpenFile(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	ctx := context.Background()
	log := fsWriteSnapshotLog(t, store)
	if err := store.SaveSnapshot(ctx, "session", fsFoldThrough(t, log, 1)); err != nil {
		t.Fatalf("SaveSnapshot at 1: %v", err)
	}
	if err := store.SaveSnapshot(ctx, "session", fsFoldThrough(t, log, 3)); err != nil {
		t.Fatalf("SaveSnapshot at 3: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := OpenFile(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { reopened.Close() })
	snap, tail, err := reopened.GetEventsForSession(ctx, "session", ReadOptions{UseSnapshots: true, After: -1})
	if err != nil {
		t.Fatalf("GetEventsForSession: %v", err)
	}
	if snap == nil || snap.Seq() != 3 {
		t.Fatalf("snapshot after reopen seq %v, want 3", snap)
	}
	if got, want := fsSeqsOf(tail), []int{4}; !reflect.DeepEqual(got, want) {
		t.Fatalf("tail seqs %v, want %v", got, want)
	}

	if err := reopened.SaveSnapshot(ctx, "session", fsFoldThrough(t, log, 1)); err != nil {
		t.Fatalf("older SaveSnapshot: %v", err)
	}
	snap, _, err = reopened.GetEventsForSession(ctx, "session", ReadOptions{UseSnapshots: true, After: -1})
	if err != nil {
		t.Fatalf("GetEventsForSession: %v", err)
	}
	if snap.Seq() != 3 {
		t.Fatalf("snapshot seq %d after the older save, want 3", snap.Seq())
	}

	bogus := history.NewHistory()
	bogus.LastSeq = 42
	if err := reopened.SaveSnapshot(ctx, "session", bogus); err == nil {
		t.Fatal("a snapshot beyond the log was accepted")
	}
}

// The arc read through a snapshot takes the opening and the task IDs from the
// snapshot's fold: the second arc's opening stays out of the first arc's
// tail, while the late task event stays in.
func FileStoreReadsAnArcThroughASnapshot(t *testing.T) {
	store := fsOpenTemp(t)
	ctx := context.Background()
	log := fsWriteSnapshotLog(t, store)

	if err := store.SaveSnapshot(ctx, "session", fsFoldThrough(t, log, 2)); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}

	ref1 := fsRef("arc-1")
	snap, tail, err := store.GetEventsForArc(ctx, ref1, ReadOptions{UseSnapshots: true, After: -1})
	if err != nil {
		t.Fatalf("GetEventsForArc: %v", err)
	}
	if snap == nil || snap.Seq() != 2 {
		t.Fatalf("snapshot seq %v, want 2", snap)
	}
	if got, want := fsSeqsOf(tail), []int{3}; !reflect.DeepEqual(got, want) {
		t.Fatalf("arc-1 tail seqs %v, want %v (arc-2's opening excluded, the task event kept)", got, want)
	}

	resumed, err := FoldEvents(snap, tail)
	if err != nil {
		t.Fatalf("FoldEvents: %v", err)
	}
	_, whole, err := store.GetEventsForArc(ctx, ref1, ReadOptions{After: -1})
	if err != nil {
		t.Fatalf("GetEventsForArc whole: %v", err)
	}
	full, err := FoldEvents(nil, whole)
	if err != nil {
		t.Fatalf("FoldEvents full: %v", err)
	}
	if !reflect.DeepEqual(fsNormalized(t, full), fsNormalized(t, resumed)) {
		t.Fatal("the snapshot arc read folded a different history than the whole-log read")
	}

	// An arc opened after the snapshot is found in the tail, and its read
	// still takes everything up to its opening — here the task event at 3.
	_, tail2, err := store.GetEventsForArc(ctx, fsRef("arc-2"), ReadOptions{UseSnapshots: true, After: -1})
	if err != nil {
		t.Fatalf("GetEventsForArc arc-2: %v", err)
	}
	if got, want := fsSeqsOf(tail2), []int{3, 4}; !reflect.DeepEqual(got, want) {
		t.Fatalf("arc-2 tail seqs %v, want %v", got, want)
	}
}

// Rotating the log moves the snapshot aside with it. Left behind, the stale
// snapshot would claim a seq range the new, empty log never reaches, and a
// snapshot-backed read of the first arc written after the rotate would report
// "no arc" — which is what /clear followed by a message looked like.
func FileRotateMovesTheSnapshotAside(t *testing.T) {
	store := fsOpenTemp(t)
	ctx := context.Background()
	log := fsWriteSnapshotLog(t, store)
	if err := store.SaveSnapshot(ctx, "session", fsFoldThrough(t, log, 4)); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}

	archived, err := store.Rotate()
	if err != nil {
		t.Fatalf("Rotate: %v", err)
	}
	if archived == "" {
		t.Fatal("Rotate archived nothing, want the old log's path")
	}
	if _, err := os.Stat(archived + ".snapshot"); err != nil {
		t.Errorf("the snapshot did not move with the log: %v", err)
	}

	// The first arc of the fresh log is found by a snapshot-backed read.
	if _, err := store.Persist(ctx, fsUserMessage("arc-3", "a fresh question")); err != nil {
		t.Fatalf("Persist after rotate: %v", err)
	}
	snap, tail, err := store.GetEventsForArc(ctx, fsRef("arc-3"), ReadOptions{UseSnapshots: true, After: -1})
	if err != nil {
		t.Fatalf("GetEventsForArc after rotate: %v", err)
	}
	if snap != nil {
		t.Errorf("the fresh log is served through a snapshot of %v, want none", snap.Seq())
	}
	if got, want := fsSeqsOf(tail), []int{0}; !reflect.DeepEqual(got, want) {
		t.Errorf("arc-3 tail seqs %v, want %v (just its opening)", got, want)
	}
}
