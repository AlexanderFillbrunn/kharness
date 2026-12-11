package history

import (
	"testing"
	"time"

	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// A DEFERRED_TOOLS_DELTA record folds into the session-level set of
// activated names, and activating a name twice changes nothing. It is
// session-level because each user message opens a new arc: the activation in
// one arc must be in force for the next.
func TestFoldCollectsActivatedDeferredToolsSessionWide(t *testing.T) {
	start := time.Date(2026, time.November, 19, 9, 0, 0, 0, time.UTC)
	arc1, arc2 := "arc-1", "arc-2"
	user := users.Actor{UserID: "user-1", TenantID: "tenant-1"}

	log := []*events.Event{
		{ID: arc1, Seq: 0, Timestamp: start, Typ: events.UserMessageEventType, CorrelationID: &arc1, Actor: user, Payload: events.UserMessagePayload{Content: events.TextContent("hi"), Actor: user}},
		{ID: "act-1", Seq: 1, Timestamp: start.Add(time.Second), Typ: events.DeferredToolsDeltaEventType, CorrelationID: &arc1, Payload: events.DeferredToolsDeltaPayload{Activated: []string{"restart_deployment", "list_pods"}}},
		{ID: arc2, Seq: 2, Timestamp: start.Add(2 * time.Second), Typ: events.UserMessageEventType, CorrelationID: &arc2, Actor: user, Payload: events.UserMessagePayload{Content: events.TextContent("again"), Actor: user}},
		{ID: "act-2", Seq: 3, Timestamp: start.Add(3 * time.Second), Typ: events.DeferredToolsDeltaEventType, CorrelationID: &arc2, Payload: events.DeferredToolsDeltaPayload{Activated: []string{"list_pods", "scale"}}},
	}

	h := foldEvents(t, log)
	got := h.ActiveDeferredTools()
	want := map[string]bool{"restart_deployment": true, "list_pods": true, "scale": true}
	if len(got) != len(want) {
		t.Fatalf("activated = %v, want %v", got, want)
	}
	for name := range want {
		if !got[name] {
			t.Errorf("activated[%s] = false, want true", name)
		}
	}
}

// The deactivated side of a DEFERRED_TOOLS_DELTA record removes names from the
// session-level set; removing a name that is not active changes nothing. One
// event can carry both sides at once.
func TestFoldDeactivatesDeferredTools(t *testing.T) {
	start := time.Date(2026, time.November, 19, 9, 0, 0, 0, time.UTC)
	arc := "arc-1"
	user := users.Actor{UserID: "user-1", TenantID: "tenant-1"}

	log := []*events.Event{
		{ID: arc, Seq: 0, Timestamp: start, Typ: events.UserMessageEventType, CorrelationID: &arc, Actor: user, Payload: events.UserMessagePayload{Content: events.TextContent("hi"), Actor: user}},
		{ID: "act-1", Seq: 1, Timestamp: start.Add(time.Second), Typ: events.DeferredToolsDeltaEventType, CorrelationID: &arc, Payload: events.DeferredToolsDeltaPayload{Activated: []string{"restart_deployment", "list_pods", "scale"}}},
		{ID: "deact-1", Seq: 2, Timestamp: start.Add(2 * time.Second), Typ: events.DeferredToolsDeltaEventType, CorrelationID: &arc, Payload: events.DeferredToolsDeltaPayload{Deactivated: []string{"list_pods", "never-active"}}},
	}

	h := foldEvents(t, log)
	got := h.ActiveDeferredTools()
	if got["list_pods"] {
		t.Errorf("list_pods still active after deactivation")
	}
	for _, name := range []string{"restart_deployment", "scale"} {
		if !got[name] {
			t.Errorf("activated[%s] = false, want true", name)
		}
	}
	if len(got) != 2 {
		t.Errorf("activated = %v, want exactly restart_deployment and scale", got)
	}
}

// A delta against an arc the fold does not know is rejected, like the
// other arc-scoped records.
func TestFoldRejectsDeltaForAnUnknownArc(t *testing.T) {
	start := time.Date(2026, time.November, 19, 9, 0, 0, 0, time.UTC)
	missing := "no-such-arc"
	_, err := Replay([]*events.Event{
		{ID: "delta-1", Seq: 0, Timestamp: start, Typ: events.DeferredToolsDeltaEventType, CorrelationID: &missing, Payload: events.DeferredToolsDeltaPayload{Activated: []string{"list_pods"}}},
	})
	if err == nil {
		t.Fatal("delta against an unknown arc folded without error")
	}
}

// A DEFERRED_TOOLS_DELTA record is transcribed as a ModelAdditionalToolsMessage
// in the position its event happened, not folded into a set at the end.
func TestProjectionTranscribesActivationsInPlace(t *testing.T) {
	start := time.Date(2026, time.November, 19, 9, 0, 0, 0, time.UTC)
	arc1 := "arc-1"
	arc2 := "arc-2"
	user := users.Actor{UserID: "user-1", TenantID: "tenant-1"}

	log := []*events.Event{
		{ID: arc1, Seq: 0, Timestamp: start, Typ: events.UserMessageEventType, CorrelationID: &arc1, Actor: user, Payload: events.UserMessagePayload{Content: events.TextContent("hi"), Actor: user}},
		{ID: "act-1", Seq: 1, Timestamp: start.Add(time.Second), Typ: events.DeferredToolsDeltaEventType, CorrelationID: &arc1, Payload: events.DeferredToolsDeltaPayload{Activated: []string{"list_pods"}}},
		{ID: arc2, Seq: 2, Timestamp: start.Add(2 * time.Second), Typ: events.UserMessageEventType, CorrelationID: &arc2, Actor: user, Payload: events.UserMessagePayload{Content: events.TextContent("again"), Actor: user}},
	}

	h := foldEvents(t, log)
	transcript, err := h.Project(arc2, DefaultModes())
	if err != nil {
		t.Fatalf("Project: %v", err)
	}
	pos := -1
	var names []string
	for i, m := range transcript.Messages {
		if a, ok := m.(ModelAdditionalToolsMessage); ok {
			pos = i
			names = a.ToolNames
		}
	}
	if pos < 0 {
		t.Fatalf("no ModelAdditionalToolsMessage in %+v", transcript.Messages)
	}
	if len(names) != 1 || names[0] != "list_pods" {
		t.Errorf("names = %v, want [list_pods]", names)
	}
	// Messages: user "hi", activation, user "again" — the activation sits at
	// index 1, its event position, not at the end.
	// The activation sits at its event position — after arc-1's opening and
	// note, before arc-2's message — not at the end of the transcript.
	if pos != len(transcript.Messages)-2 {
		t.Errorf("activation at index %d of %d messages, want the second-to-last (its event position)", pos, len(transcript.Messages))
	}
}
