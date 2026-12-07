package history

import (
	"testing"
	"time"

	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

func mediaMessageEvent() *events.Event {
	arc := "arc-1"
	return &events.Event{
		SessionID: "s1", ID: "e1", Seq: 0, Timestamp: time.Unix(0, 0),
		Typ: events.UserMessageEventType, CorrelationID: &arc,
		Actor: users.Actor{UserID: "alice"},
		Payload: events.UserMessagePayload{
			Content: []events.ContentPart{
				{Text: "what is in this screenshot?"},
				{Media: &events.MediaRef{Key: "k1", Mime: "image/png", Size: 100, SHA256: "abc"}},
			},
			Actor: users.Actor{UserID: "alice"},
		},
	}
}

func TestProjectionCarriesMediaParts(t *testing.T) {
	h := foldEvents(t, []*events.Event{mediaMessageEvent()})
	transcript, err := h.Project(h.Arcs[0].ID, DefaultModes())
	if err != nil {
		t.Fatalf("project: %v", err)
	}
	if len(transcript.Messages) == 0 {
		t.Fatal("empty transcript")
	}
	opening, ok := transcript.Messages[0].(ModelTextMessage)
	if !ok {
		t.Fatalf("first message is %T, want ModelTextMessage", transcript.Messages[0])
	}
	if len(opening.Parts) != 2 || opening.Parts[1].Media == nil || opening.Parts[1].Media.Key != "k1" {
		t.Errorf("opening parts = %+v, want text plus the media ref", opening.Parts)
	}
	if got := events.PartsText(opening.Parts); got != "what is in this screenshot?\n[image/png k1]" {
		t.Errorf("opening text = %q, want text with a media placeholder", got)
	}
}

func TestEstimateCountsMediaParts(t *testing.T) {
	h := foldEvents(t, []*events.Event{mediaMessageEvent()})
	textOnly := EstimateTokens("what is in this screenshot?\n[image/png k1]")
	if got := h.EstimateArc(h.Arcs[0]); got != textOnly+MediaTokenEstimate {
		t.Errorf("EstimateArc = %d, want %d (text plus one media part)", got, textOnly+MediaTokenEstimate)
	}
}

func TestToolResultCarriesPartsIntoTheTranscript(t *testing.T) {
	arc := "arc-1"
	evs := []*events.Event{
		{SessionID: "s1", ID: "e1", Seq: 0, Timestamp: time.Unix(0, 0), Typ: events.UserMessageEventType, CorrelationID: &arc,
			Payload: events.UserMessagePayload{Content: events.TextContent("take a screenshot")}},
		{SessionID: "s1", ID: "e2", Seq: 1, Timestamp: time.Unix(0, 0), Typ: events.AssistantMessageEventType, CorrelationID: &arc,
			Payload: events.AssistantMessagePayload{ModelID: "gpt-5", Content: "looking"}},
		{SessionID: "s1", ID: "e3", Seq: 2, Timestamp: time.Unix(0, 0), Typ: events.ToolCallEventType, CorrelationID: &arc,
			Payload: events.ToolCallPayload{MessageID: "e2", VendorID: "v1", ToolName: "screenshot", Args: map[string]any{}}},
		{SessionID: "s1", ID: "e4", Seq: 3, Timestamp: time.Unix(0, 0), Typ: events.ToolResultEventType, CorrelationID: &arc,
			Payload: events.ToolResultPayload{
				CausationID: "e3",
				Result: events.ToolResult{
					Text:  "here it is",
					Parts: []events.ContentPart{{Media: &events.MediaRef{Key: "shot-1", Mime: "image/png"}}},
				},
			}},
	}
	h := foldEvents(t, evs)
	transcript, err := h.Project(arc, DefaultModes())
	if err != nil {
		t.Fatalf("project: %v", err)
	}
	var toolMsg *ModelToolMessage
	for i := range transcript.Messages {
		if m, ok := transcript.Messages[i].(ModelToolMessage); ok {
			toolMsg = &m
		}
	}
	if toolMsg == nil {
		t.Fatal("no tool message in the transcript")
	}
	if got := events.PartsText(toolMsg.Parts); got != "here it is\n[image/png shot-1]" {
		t.Errorf("tool text = %q, want the result text with a media placeholder", got)
	}
	if len(toolMsg.Parts) != 2 || toolMsg.Parts[1].Media == nil || toolMsg.Parts[1].Media.Key != "shot-1" {
		t.Errorf("tool parts = %+v, want text then the media ref", toolMsg.Parts)
	}
}
