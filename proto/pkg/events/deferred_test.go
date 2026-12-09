package events

import (
	"encoding/json"
	"testing"
)

// The deferred-tool activation record round-trips through the JSON codec as
// its concrete payload type, so a log line written by one process decodes in
// another.
func TestDeferredToolsPayloadsRoundTrip(t *testing.T) {
	codec := JSONCodec{}
	payloads := []EventPayload{
		ActivateDeferredToolsPayload{ToolNames: []string{"restart_deployment", "list_pods"}},
		DeactivateDeferredToolsPayload{ToolNames: []string{"list_pods"}},
	}
	for _, payload := range payloads {
		encoded, err := codec.Encode(payload)
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		decoded, err := codec.Decode(payload.EventType(), encoded)
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		again, err := json.Marshal(decoded)
		if err != nil {
			t.Fatalf("re-marshal: %v", err)
		}
		if string(again) != string(encoded) {
			t.Errorf("round trip changed the payload:\n got %s\nwant %s", again, encoded)
		}
	}
}

// An event decodes its payload by its type, so an ACTIVATE_DEFERRED_TOOLS
// line reads back as an ActivateDeferredToolsPayload.
func TestEventUnmarshalDecodesActivateDeferredToolsByType(t *testing.T) {
	line := `{
		"session_id": "s1", "agent_id": "a1", "id": "ev-7", "seq": 12,
		"timestamp": "2026-11-19T09:00:00Z", "type": "ACTIVATE_DEFERRED_TOOLS",
		"correlation_id": "arc-1",
		"payload": {"tool_names": ["restart_deployment"]}
	}`
	var ev Event
	if err := json.Unmarshal([]byte(line), &ev); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	payload, ok := ev.Payload.(ActivateDeferredToolsPayload)
	if !ok {
		t.Fatalf("payload is %T, want ActivateDeferredToolsPayload", ev.Payload)
	}
	if len(payload.ToolNames) != 1 || payload.ToolNames[0] != "restart_deployment" {
		t.Errorf("tool names = %v, want [restart_deployment]", payload.ToolNames)
	}
}
