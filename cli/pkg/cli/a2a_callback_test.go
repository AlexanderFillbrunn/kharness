package cli

import (
	"testing"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
)

func TestA2ACallbackModes(t *testing.T) {
	for _, mode := range []string{"", "in_process", "api", "stream"} {
		if _, err := a2aCallback(A2ACallbackConfig{Mode: mode}); err != nil {
			t.Errorf("mode %q: %v", mode, err)
		}
	}
	if _, err := a2aCallback(A2ACallbackConfig{Mode: "carrier-pigeon"}); err == nil {
		t.Error("unknown mode was accepted")
	}
	c, err := a2aCallback(A2ACallbackConfig{Mode: "api", APIURL: "https://api.example.com"})
	if err != nil || c.Mode != agent.A2ACallbackAPI || c.APIURL != "https://api.example.com" {
		t.Errorf("api callback = %+v, %v", c, err)
	}
}
