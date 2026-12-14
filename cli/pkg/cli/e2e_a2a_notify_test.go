package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// mockA2APush is a fake A2A agent that supports push notifications: it records
// the task's push config and immediately POSTs a completion notification to
// the registered URL (synchronously, so the test is deterministic), naming
// the task by the ID the client sent in message/send.
type mockA2APush struct {
	url string

	mu       sync.Mutex
	setCalls []string // the registered push URLs
	taskID   string   // the task ID the launch carried
	notified bool
	lastPush string
}

func newMockA2APush(t *testing.T) *mockA2APush {
	t.Helper()
	m := &mockA2APush{}
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/.well-known/agent-card.json" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name": "remote", "description": "a remote agent",
				"url":          m.url,
				"capabilities": map[string]any{"pushNotifications": true},
				"skills": []any{map[string]any{
					"id": "research", "name": "Research", "description": "researches a topic",
				}},
			})
			return
		}
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var params map[string]any
		_ = json.Unmarshal(req.Params, &params)

		var result any = map[string]any{}
		switch req.Method {
		case "message/send":
			msg, _ := params["message"].(map[string]any)
			m.mu.Lock()
			m.taskID, _ = msg["taskId"].(string)
			m.mu.Unlock()
			result = map[string]any{
				"kind": "task", "id": "srv-task-1", "contextId": "ctx-1",
				"status": map[string]any{"state": "submitted"},
			}
		case "tasks/pushNotificationConfig/set":
			cfg, _ := params["pushNotificationConfig"].(map[string]any)
			pushURL, _ := cfg["url"].(string)
			m.mu.Lock()
			m.setCalls = append(m.setCalls, pushURL)
			taskID := m.taskID
			m.mu.Unlock()
			// Push the completion immediately, naming the task by the
			// server's own ID — the hard case: the push lands before Start
			// returns, so only the launch-result external ref (persisted
			// before the config is set) can resolve it.
			note := map[string]any{
				"kind": "task", "id": "srv-task-1",
				"status": map[string]any{
					"state":   "completed",
					"message": map[string]any{"role": "agent", "parts": []any{map[string]any{"kind": "text", "text": "research done: 42 findings"}}},
				},
			}
			body, _ := json.Marshal(note)
			resp, err := http.Post(pushURL, "application/json", bytes.NewReader(body))
			if err != nil {
				http.Error(w, "push failed: "+err.Error(), http.StatusBadGateway)
				return
			}
			respBody, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			m.mu.Lock()
			m.notified = resp.StatusCode == http.StatusOK
			m.lastPush = fmt.Sprintf("%d %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
			m.mu.Unlock()
			result = map[string]any{"taskId": taskID, "pushNotificationConfig": cfg}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result})
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	m.url = server.URL
	return m
}

func (m *mockA2APush) pushSets() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.setCalls...)
}

func (m *mockA2APush) wasNotified() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.notified
}

func (m *mockA2APush) lastPushResult() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.lastPush
}

// TestE2EA2APushNotificationSettlesTask: the remote A2A agent is told the
// CLI's notification URL per task, pushes a completion to it, and the push
// lands in the session log as the task's ASYNC_TASK_RESULT.
func TestE2EA2APushNotificationSettlesTask(t *testing.T) {
	a2a := newMockA2APush(t)
	llm := scriptedResponses(t,
		sseToolCall("call_1", "research", `{"args":{"topic":"kubernetes"}}`),
		sseText("resp_2", "research task started"),
	)
	session := filepath.Join(t.TempDir(), "s.jsonl")
	agentPath, cliPath := writeE2EConfig(t, llm.URL, fmt.Sprintf("a2a_agents:\n  - name: remote\n    base_url: %s\n", a2a.url))

	var stdout, stderr bytes.Buffer
	code := Run(context.Background(), []string{"-c", agentPath, "--cli-config", cliPath, "-s", session, "research kubernetes"}, &stdout, &stderr)
	if code != ExitOK {
		t.Fatalf("exit = %d, stderr = %s", code, stderr.String())
	}

	// the agent registered the CLI's loopback URL for the task
	sets := a2a.pushSets()
	if len(sets) != 1 || !strings.HasPrefix(sets[0], "http://127.0.0.1:") || !strings.HasSuffix(sets[0], "/a2a/notify") {
		t.Errorf("push config sets = %v, want one loopback /a2a/notify URL", sets)
	}
	if !a2a.wasNotified() {
		t.Error("the mock's push notification was not accepted (non-200)")
	}

	// the notification landed in the session log as the task's result
	data := string(mustRead(t, session))
	if !strings.Contains(data, `"type":"ASYNC_TASK_RESULT"`) {
		t.Errorf("session log has no ASYNC_TASK_RESULT: %s", data)
	}
	if !strings.Contains(data, "research done: 42 findings") || !strings.Contains(data, "SUCCESS") {
		t.Errorf("session log missing the pushed result: %s", data)
	}
}
