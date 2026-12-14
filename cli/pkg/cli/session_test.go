package cli

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
)

func TestParseInputLinesTakesEventsAndLiteralText(t *testing.T) {
	data := "{\"type\":\"USER_MESSAGE\",\"payload\":{\"content\":[{\"text\":\"from jsonl\"}],\"actor\":{}}}\n" +
		"just a line of text\n" +
		"{\"type\":\"USER_MESSAGE\",\"payload\":{\"content\":[{\"text\":\"second event\"}],\"actor\":{}}}"
	evs, err := parseInputLines([]byte(data))
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 3 {
		t.Fatalf("got %d events, want 3", len(evs))
	}
	if evs[0].Typ != events.UserMessageEventType || evs[2].Typ != events.UserMessageEventType {
		t.Errorf("jsonl lines not taken as events: %v %v", evs[0].Typ, evs[2].Typ)
	}
	if evs[1].Typ != events.UserMessageEventType {
		t.Errorf("literal line = %v, want a user message", evs[1].Typ)
	}
	if contentText(evs[1].Payload.(events.UserMessagePayload).Content) != "just a line of text" {
		t.Errorf("literal text = %v", evs[1].Payload)
	}
}

func TestRenderModes(t *testing.T) {
	evs := []*events.Event{
		{Typ: events.UserMessageEventType, Payload: events.UserMessagePayload{Content: []events.ContentPart{{Text: "q"}}}},
		{Typ: events.AssistantMessageEventType, Payload: events.AssistantMessagePayload{Content: "first"}},
		{Typ: events.ToolCallEventType, Payload: events.ToolCallPayload{ToolName: "read", Args: map[string]any{"path": "a"}}},
		{Typ: events.ToolResultEventType, Payload: events.ToolResultPayload{Result: "data", IsError: false}},
		{Typ: events.AssistantMessageEventType, Payload: events.AssistantMessagePayload{Content: "final answer"}},
	}
	var final, text, full bytes.Buffer
	render(&final, evs, "final")
	render(&text, evs, "text")
	render(&full, evs, "full")
	if strings.TrimSpace(final.String()) != "final answer" {
		t.Errorf("final = %q", final.String())
	}
	if !strings.Contains(text.String(), "first") || !strings.Contains(text.String(), "final answer") {
		t.Errorf("text = %q", text.String())
	}
	for _, want := range []string{"user: q", "assistant: final answer", "tool call: read", "tool result"} {
		if !strings.Contains(full.String(), want) {
			t.Errorf("full missing %q: %q", want, full.String())
		}
	}
}

func TestSessionFileRoundTrip(t *testing.T) {
	path := t.TempDir() + "/s.jsonl"
	store, err := common.OpenFile(path)
	if err != nil {
		t.Fatal(err)
	}
	ev := userMessageEvent("e1", "hello", "alice")
	ev.SessionID = sessionID
	ev.Seq = 0
	ev.Timestamp = time.Now()
	if _, err := store.Persist(t.Context(), ev); err != nil {
		t.Fatal(err)
	}
	store.Close()

	// resume: read it back
	store2, err := common.OpenFile(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store2.Close()
	_, evs, err := store2.GetEventsForSession(t.Context(), sessionID, common.ReadOptions{After: -1})
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 1 {
		t.Fatalf("resumed %d events", len(evs))
	}
	if pl, ok := evs[0].Payload.(events.UserMessagePayload); !ok || contentText(pl.Content) != "hello" {
		t.Errorf("resumed event = %+v", evs[0].Payload)
	}
}
