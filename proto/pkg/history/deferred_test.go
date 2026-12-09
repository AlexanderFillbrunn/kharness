package history

import (
	"testing"
	"time"

	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// An ACTIVATE_DEFERRED_TOOLS record folds into the session-level set of
// activated names, and activating a name twice changes nothing. It is
// session-level because each user message opens a new arc: the activation in
// one arc must be in force for the next.
func TestFoldCollectsActivatedDeferredToolsSessionWide(t *testing.T) {
	start := time.Date(2026, time.November, 19, 9, 0, 0, 0, time.UTC)
	arc1, arc2 := "arc-1", "arc-2"
	user := users.Actor{UserID: "user-1", TenantID: "tenant-1"}

	log := []*events.Event{
		{ID: arc1, Seq: 0, Timestamp: start, Typ: events.UserMessageEventType, CorrelationID: &arc1, Actor: user, Payload: events.UserMessagePayload{Content: events.TextContent("hi"), Actor: user}},
		{ID: "act-1", Seq: 1, Timestamp: start.Add(time.Second), Typ: events.ActivateDeferredToolsEventType, CorrelationID: &arc1, Payload: events.ActivateDeferredToolsPayload{ToolNames: []string{"restart_deployment", "list_pods"}}},
		{ID: arc2, Seq: 2, Timestamp: start.Add(2 * time.Second), Typ: events.UserMessageEventType, CorrelationID: &arc2, Actor: user, Payload: events.UserMessagePayload{Content: events.TextContent("again"), Actor: user}},
		{ID: "act-2", Seq: 3, Timestamp: start.Add(3 * time.Second), Typ: events.ActivateDeferredToolsEventType, CorrelationID: &arc2, Payload: events.ActivateDeferredToolsPayload{ToolNames: []string{"list_pods", "scale"}}},
	}

	h := foldEvents(t, log)
	got := h.ActivatedDeferredTools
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

// A DEACTIVATE_DEFERRED_TOOLS record removes names from the session-level set;
// removing a name that is not active changes nothing.
func TestFoldDeactivatesDeferredTools(t *testing.T) {
	start := time.Date(2026, time.November, 19, 9, 0, 0, 0, time.UTC)
	arc := "arc-1"
	user := users.Actor{UserID: "user-1", TenantID: "tenant-1"}

	log := []*events.Event{
		{ID: arc, Seq: 0, Timestamp: start, Typ: events.UserMessageEventType, CorrelationID: &arc, Actor: user, Payload: events.UserMessagePayload{Content: events.TextContent("hi"), Actor: user}},
		{ID: "act-1", Seq: 1, Timestamp: start.Add(time.Second), Typ: events.ActivateDeferredToolsEventType, CorrelationID: &arc, Payload: events.ActivateDeferredToolsPayload{ToolNames: []string{"restart_deployment", "list_pods", "scale"}}},
		{ID: "deact-1", Seq: 2, Timestamp: start.Add(2 * time.Second), Typ: events.DeactivateDeferredToolsEventType, CorrelationID: &arc, Payload: events.DeactivateDeferredToolsPayload{ToolNames: []string{"list_pods", "never-active"}}},
	}

	h := foldEvents(t, log)
	got := h.ActivatedDeferredTools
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

// An activation against an arc the fold does not know is rejected, like the
// other arc-scoped records.
func TestFoldRejectsActivationForAnUnknownArc(t *testing.T) {
	start := time.Date(2026, time.November, 19, 9, 0, 0, 0, time.UTC)
	missing := "no-such-arc"
	_, err := Replay([]*events.Event{
		{ID: "act-1", Seq: 0, Timestamp: start, Typ: events.ActivateDeferredToolsEventType, CorrelationID: &missing, Payload: events.ActivateDeferredToolsPayload{ToolNames: []string{"list_pods"}}},
	})
	if err == nil {
		t.Fatal("activation against an unknown arc folded without error")
	}
}
