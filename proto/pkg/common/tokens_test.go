package common

import (
	"encoding/json"
	"strings"
	"testing"
)

// The end mark is explicit: End marshals as "end":true and is omitted on
// ordinary tokens.
func TestStreamTokenEndFlagJSON(t *testing.T) {
	end := StreamToken{SessionID: "s", MessageID: "m", Seq: 4, End: true}
	raw, err := json.Marshal(end)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"end":true`) {
		t.Fatalf("end mark JSON = %s, want \"end\":true", raw)
	}

	ordinary := StreamToken{SessionID: "s", MessageID: "m", Content: "hi", Seq: 1}
	raw, err = json.Marshal(ordinary)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), `"end"`) {
		t.Fatalf("ordinary token JSON = %s, want no \"end\" key", raw)
	}
}
