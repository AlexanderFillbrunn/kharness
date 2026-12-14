package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/ingress"
)

// TestE2EA2ACallbackModeAPI: with a2a_callback mode "api" the CLI starts no
// listener and advertises the API service's notify URL; the remote pushes
// there and the API-side webhook reports the result into its log.
func TestE2EA2ACallbackModeAPI(t *testing.T) {
	a2a := newMockA2APush(t)
	llm := scriptedResponses(t,
		sseToolCall("call_1", "research", `{"args":{"topic":"kubernetes"}}`),
		sseText("resp_2", "research task started"),
	)
	session := filepath.Join(t.TempDir(), "s.jsonl")
	// The API side: the shared ingress webhook, the way the api service serves
	// POST /a2a/notify in a multi-service deployment. It reads the CLI's
	// session log (the shared store) and reports into its own log handle.
	apiLog := filepath.Join(t.TempDir(), "api.jsonl")
	apiStore, err := common.OpenFile(apiLog)
	if err != nil {
		t.Fatal(err)
	}
	defer apiStore.Close()
	apiReader, err := common.OpenFile(session)
	if err != nil {
		t.Fatal(err)
	}
	defer apiReader.Close()
	// The API reads the shared log through the reader and writes reports through
	// its own handle, as a service with the shared store would.
	reports, err := ingress.NewTaskReports(common.MintIdentity(apiStore), apiReader, ingress.RemoteKinds{}, noopEnqueuer{})
	if err != nil {
		t.Fatal(err)
	}
	resolve := func(ctx context.Context, id string) (common.TaskRef, error) {
		return ingress.ResolveTaskInSession(ctx, apiReader, sessionID, id)
	}
	apiSrv := httptest.NewServer(ingress.A2AWebhook(reports, resolve, "e2e"))
	defer apiSrv.Close()

	agentPath, cliPath := writeE2EConfig(t, llm.URL,
		fmt.Sprintf("a2a_agents:\n  - name: remote\n    base_url: %s\na2a_callback:\n  mode: api\n  api_url: %s\n", a2a.url, apiSrv.URL))

	var stdout, stderr bytes.Buffer
	code := Run(context.Background(), []string{"-c", agentPath, "--cli-config", cliPath, "-s", session, "research kubernetes"}, &stdout, &stderr)
	if code != ExitOK {
		t.Fatalf("exit = %d, stderr = %s", code, stderr.String())
	}
	sets := a2a.pushSets()
	if len(sets) != 1 || sets[0] != apiSrv.URL {
		t.Errorf("push config sets = %v, want exactly the API URL %s", sets, apiSrv.URL)
	}
	if !a2a.wasNotified() {
		t.Errorf("the mock's push to the API URL was not accepted: %s", a2a.lastPushResult())
	}
	// The result landed in the API's log, reported by the webhook handler.
	_, evs, err := apiStore.GetEventsForSession(context.Background(), sessionID, common.ReadOptions{After: -1})
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, ev := range evs {
		if ev.Typ == "ASYNC_TASK_RESULT" && strings.Contains(fmt.Sprint(ev.Payload), "42 findings") {
			found = true
		}
	}
	if !found {
		t.Errorf("API log has no ASYNC_TASK_RESULT with the pushed text: %v", evs)
	}
}

// mockA2AStream is a fake A2A agent that answers message/stream with SSE
// events: a task, a working update, and a final completed update.
type mockA2AStream struct {
	url     string
	mu      sync.Mutex
	setSeen bool
}

func newMockA2AStream(t *testing.T) *mockA2AStream {
	t.Helper()
	m := &mockA2AStream{}
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/.well-known/agent-card.json" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name": "remote", "url": m.url,
				"capabilities": map[string]any{"streaming": true},
				"skills": []any{map[string]any{
					"id": "research", "name": "Research", "description": "researches a topic",
				}},
			})
			return
		}
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req.Method == "tasks/pushNotificationConfig/set" {
			m.mu.Lock()
			m.setSeen = true
			m.mu.Unlock()
		}
		if req.Method != "message/stream" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{}})
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		write := func(ev string) {
			fmt.Fprintf(w, "data: {\"jsonrpc\":\"2.0\",\"id\":%s,\"result\":%s}\n\n", string(req.ID), ev)
		}
		write(`{"kind":"task","id":"srv-task-9","contextId":"ctx-1","status":{"state":"submitted"}}`)
		write(`{"kind":"status-update","taskId":"srv-task-9","contextId":"ctx-1","status":{"state":"working"},"final":false}`)
		write(`{"kind":"status-update","taskId":"srv-task-9","contextId":"ctx-1","status":{"state":"completed","message":{"role":"agent","parts":[{"kind":"text","text":"stream result: 7 notes"}]}},"final":true}`)
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	m.url = server.URL
	return m
}

func (m *mockA2AStream) pushSetSeen() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.setSeen
}

// TestE2EA2ACallbackModeStream: with a2a_callback mode "stream" no push config
// is registered; the launch's message/stream events are reported in-process and
// the final one settles the task in the session log.
func TestE2EA2ACallbackModeStream(t *testing.T) {
	a2a := newMockA2AStream(t)
	llm := scriptedResponses(t,
		sseToolCall("call_1", "research", `{"args":{"topic":"kubernetes"}}`),
		sseText("resp_2", "research task started"),
	)
	session := filepath.Join(t.TempDir(), "s.jsonl")
	agentPath, cliPath := writeE2EConfig(t, llm.URL,
		fmt.Sprintf("a2a_agents:\n  - name: remote\n    base_url: %s\na2a_callback:\n  mode: stream\n", a2a.url))

	var stdout, stderr bytes.Buffer
	code := Run(context.Background(), []string{"-c", agentPath, "--cli-config", cliPath, "-s", session, "research kubernetes"}, &stdout, &stderr)
	if code != ExitOK {
		t.Fatalf("exit = %d, stderr = %s", code, stderr.String())
	}
	if a2a.pushSetSeen() {
		t.Error("stream mode registered a push config; it should not")
	}
	data := string(mustRead(t, session))
	if !strings.Contains(data, `"type":"ASYNC_TASK_RESULT"`) || !strings.Contains(data, "stream result: 7 notes") {
		t.Errorf("session log missing the streamed final result: %s", data)
	}
}

// An unknown a2a_callback mode is a usage error.
func TestE2EA2ACallbackModeUnknown(t *testing.T) {
	llm := scriptedResponses(t, sseText("resp_1", "unused"))
	agentPath, cliPath := writeE2EConfig(t, llm.URL, "a2a_agents:\n  - name: remote\n    base_url: http://127.0.0.1:1\na2a_callback:\n  mode: carrier-pigeon\n")

	var stdout, stderr bytes.Buffer
	code := Run(context.Background(), []string{"-c", agentPath, "--cli-config", cliPath, "q"}, &stdout, &stderr)
	if code != ExitUsage || !strings.Contains(stderr.String(), "a2a_callback") {
		t.Errorf("exit = %d, stderr = %q, want exit %d naming a2a_callback", code, stderr.String(), ExitUsage)
	}
}
