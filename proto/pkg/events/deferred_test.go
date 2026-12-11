package events

import (
	"encoding/json"
	"testing"
)

// The deferred-tool delta record round-trips through the JSON codec as
// its concrete payload type, so a log line written by one process decodes in
// another.
func TestDeferredToolsPayloadsRoundTrip(t *testing.T) {
	codec := JSONCodec{}
	payloads := []EventPayload{
		DeferredToolsDeltaPayload{Activated: []string{"restart_deployment", "list_pods"}},
		DeferredToolsDeltaPayload{Deactivated: []string{"list_pods"}},
		DeferredToolsDeltaPayload{Activated: []string{"scale"}, Deactivated: []string{"list_pods"}},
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

// An event decodes its payload by its type, so a DEFERRED_TOOLS_DELTA
// line reads back as a DeferredToolsDeltaPayload.
func TestEventUnmarshalDecodesDeferredToolsDeltaByType(t *testing.T) {
	line := `{
		"session_id": "s1", "agent_id": "a1", "id": "ev-7", "seq": 12,
		"timestamp": "2026-11-19T09:00:00Z", "type": "DEFERRED_TOOLS_DELTA",
		"correlation_id": "arc-1",
		"payload": {"activated": ["restart_deployment"], "deactivated": ["list_pods"]}
	}`
	var ev Event
	if err := json.Unmarshal([]byte(line), &ev); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	payload, ok := ev.Payload.(DeferredToolsDeltaPayload)
	if !ok {
		t.Fatalf("payload is %T, want DeferredToolsDeltaPayload", ev.Payload)
	}
	if len(payload.Activated) != 1 || payload.Activated[0] != "restart_deployment" {
		t.Errorf("activated = %v, want [restart_deployment]", payload.Activated)
	}
	if len(payload.Deactivated) != 1 || payload.Deactivated[0] != "list_pods" {
		t.Errorf("deactivated = %v, want [list_pods]", payload.Deactivated)
	}
}
