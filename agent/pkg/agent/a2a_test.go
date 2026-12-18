package agent

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"fillbrunn.ai/kube-agent/inmeminfra/pkg/inmeminfra"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// a2aFixture is a fake A2A agent: an agent card with one skill and a JSON-RPC
// endpoint that records what it was called with.
type a2aFixture struct {
	server *httptest.Server

	mu        sync.Mutex
	calls     []string
	lastSend  map[string]any
	cancelID  string
	pushURL   string
	streaming bool
	auth      string
	auths     []string
	tenant    string
	getStates []string // scripted states for tasks/get, last one repeats
	getMsgs   []string // optional status message per tasks/get
	getCount  int
}

func newA2AFixture(t *testing.T) *a2aFixture {
	t.Helper()
	f := &a2aFixture{}
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.auth = r.Header.Get("Authorization")
		f.auths = append(f.auths, f.auth)
		f.tenant = r.Header.Get("X-Tenant")
		f.mu.Unlock()
		if r.Method == http.MethodGet && r.URL.Path == "/.well-known/agent-card.json" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name": "remote", "description": "a remote agent",
				"url": f.server.URL,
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
			JSONRPC string          `json:"jsonrpc"`
			ID      json.RawMessage `json:"id"`
			Method  string          `json:"method"`
			Params  json.RawMessage `json:"params"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var params map[string]any
		_ = json.Unmarshal(req.Params, &params)
		f.mu.Lock()
		f.calls = append(f.calls, req.Method)
		streaming := f.streaming && req.Method == "message/stream"
		if streaming {
			f.mu.Unlock()
			w.Header().Set("Content-Type", "text/event-stream")
			ev := func(state string, final bool) {
				raw, _ := json.Marshal(map[string]any{
					"jsonrpc": "2.0", "id": "1",
					"result": map[string]any{
						"kind": "status-update", "taskId": "srv-task-1", "contextId": "ctx-1",
						"status": map[string]any{"state": state}, "final": final,
					},
				})
				_, _ = w.Write([]byte("data: " + string(raw) + "\n\n"))
				if fl, ok := w.(http.Flusher); ok {
					fl.Flush()
				}
			}
			ev("working", false)
			ev("completed", true)
			return
		}
		if false {
			w.Header().Set("Content-Type", "text/event-stream")
			ev := func(state string, final bool) {
				raw, _ := json.Marshal(map[string]any{
					"jsonrpc": "2.0", "id": "1",
					"result": map[string]any{
						"kind": "status-update", "taskId": "srv-task-1", "contextId": "ctx-1",
						"status": map[string]any{"state": state}, "final": final,
					},
				})
				_, _ = w.Write([]byte("data: " + string(raw) + "\n\n"))
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
			}
			ev("working", false)
			ev("completed", true)
			return
		}
		if req.Method == "message/send" {
			f.lastSend, _ = params["message"].(map[string]any)
		}
		if req.Method == "tasks/cancel" {
			f.cancelID, _ = params["id"].(string)
		}
		if req.Method == "tasks/pushNotificationConfig/set" {
			if cfg, ok := params["pushNotificationConfig"].(map[string]any); ok {
				f.pushURL, _ = cfg["url"].(string)
			}
		}
		f.mu.Unlock()

		var result any
		switch req.Method {
		case "message/send":
			result = map[string]any{
				"kind": "task", "id": "srv-task-1", "contextId": "ctx-1",
				"status": map[string]any{"state": "submitted"},
			}
		case "tasks/cancel":
			result = map[string]any{
				"kind": "task", "id": "srv-task-1",
				"status": map[string]any{"state": "canceled"},
			}
		case "tasks/pushNotificationConfig/set":
			result = params
		case "tasks/get":
			state := "completed"
			f.mu.Lock()
			f.getCount++
			i := f.getCount - 1
			if len(f.getStates) > 0 {
				if i >= len(f.getStates) {
					i = len(f.getStates) - 1
				}
				state = f.getStates[i]
			}
			msg := ""
			if len(f.getMsgs) > 0 {
				msg = f.getMsgs[min(i, len(f.getMsgs)-1)]
			}
			f.mu.Unlock()
			st := map[string]any{"state": state}
			if msg != "" {
				st["message"] = map[string]any{"role": "agent", "parts": []any{map[string]any{"kind": "text", "text": msg}}}
			}
			result = map[string]any{
				"kind": "task", "id": "srv-task-1", "contextId": "ctx-1",
				"status": st,
			}
		default:
			result = map[string]any{}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result})
	})
	f.server = httptest.NewServer(mux)
	t.Cleanup(f.server.Close)
	return f
}

// a2aSourceOpt builds one A2A agent as a task source and returns the option
// offering its skills as kinds "<name>/<skill>" with the source's controller.
func a2aSourceOpt(t *testing.T, ctx context.Context, secrets common.SecretStore, cfg A2AConfig) AgentOption {
	t.Helper()
	src, err := A2ASource(ctx, secrets, cfg, nil)
	if err != nil {
		t.Fatalf("A2ASource: %v", err)
	}
	return WithTasks(src.Tasks, src.Controller)
}

// A2ASource offers the card's skills as task kinds, and a run with no controller
// of its own starts the task through the agent's own source: the launch
// carries our task ID as the A2A taskId and the session as the contextId, and
// the server's task ID comes back as the launch result's external ref.
func TestA2AStartsRemoteTasks(t *testing.T) {
	fx := newA2AFixture(t)
	llm := &scriptedLLM{replies: []*LLMResponse{toolCallReply("call_1", "remote/research", map[string]any{"args": map[string]any{"topic": "kubernetes"}}), finalReply("started")}}
	agent, err := NewAgentLoop(nil, a2aSourceOpt(t, context.Background(), testSecrets{"fs_mcp_token": "secret-token", "a2a_token": "secret"}, A2AConfig{Name: "remote", BaseURL: fx.server.URL}))
	if err != nil {
		t.Fatalf("NewAgentLoop: %v", err)
	}

	// The skill is offered as a task kind on the model-facing surface, with
	// the launch envelope {contextId?, args} as its args schema.
	names := toolNames(taskToolSet{agent.tasks}.All())
	found := false
	for _, n := range names {
		if n == "remote/research" {
			found = true
		}
	}
	if !found {
		t.Fatalf("task tools = %v, want the card's research skill", names)
	}
	var meta common.Task
	for _, task := range agent.tasks.All() {
		if task.Name == "remote/research" {
			meta = task
		}
	}
	schema, ok := meta.InputSchema.(map[string]any)
	if !ok {
		t.Fatalf("remote/research input schema = %#v, want the launch envelope object", meta.InputSchema)
	}
	props, _ := schema["properties"].(map[string]any)
	cid, ok := props["contextId"].(map[string]any)
	if !ok {
		t.Fatalf("launch envelope properties = %v, want a contextId property", props)
	}
	if _, ok := props["args"]; !ok {
		t.Errorf("launch envelope properties = %v, want an args property", props)
	}
	desc, _ := cid["description"].(string)
	for _, want := range []string{"conversation", "follow-up", "launch response"} {
		if !strings.Contains(desc, want) {
			t.Errorf("contextId description = %q, want it to explain the %q", desc, want)
		}
	}

	persistor := &fakePersistor{next: 1}
	h := userArcHistory(t)
	// No RunOptions.Controller: the agent's own task source stands in.
	if err := agent.Run(context.Background(), RunOptions{LLM: llm, SessionMedia: inmeminfra.NewMemMediaStore(), Persistor: persistor, History: h, ArcID: testArcID}); err != nil {
		t.Fatalf("Run: %v", err)
	}

	invokes := persistedOfType(persistor, events.AsyncTaskInvokeEventType)
	if len(invokes) != 1 {
		t.Fatalf("persisted %d ASYNC_TASK_INVOKE events, want 1", len(invokes))
	}
	launchResults := persistedOfType(persistor, events.AsyncTaskLaunchResultEventType)
	if len(launchResults) != 1 {
		t.Fatalf("persisted %d ASYNC_TASK_LAUNCH_RESULT events, want 1", len(launchResults))
	}
	lr := launchResults[0].Payload.(events.AsyncTaskLaunchResultPayload)
	if !lr.Launched || lr.ExternalRef != "srv-task-1" || lr.CausationID != invokes[0].ID {
		t.Errorf("launch result = %+v, want launched, causation %s, external ref srv-task-1", lr, invokes[0].ID)
	}

	fx.mu.Lock()
	send := fx.lastSend
	calls := append([]string(nil), fx.calls...)
	fx.mu.Unlock()
	// The run had no controller of its own, so the agent's source stood in
	// without a session binding: no taskId is sent (the server assigns one and
	// the reply's task ID became the ExternalRef), no contextId is sent, and
	// the parts carry the envelope's inner args only.
	if _, ok := send["taskId"]; ok {
		t.Errorf("message/send carried taskId=%v, want none: the server assigns the task ID", send["taskId"])
	}
	if _, ok := send["contextId"]; ok {
		t.Errorf("message/send carried contextId=%v, want none: the server generates a new context", send["contextId"])
	}
	parts, _ := send["parts"].([]any)
	if len(parts) != 1 {
		t.Fatalf("message parts = %v, want the one data part", send["parts"])
	}
	part, _ := parts[0].(map[string]any)
	if data, _ := part["data"].(map[string]any); data["topic"] != "kubernetes" || len(data) != 1 {
		t.Errorf("message part = %v, want only the inner args, no envelope keys", part)
	}
	if len(calls) == 0 || calls[0] != "message/send" {
		t.Errorf("RPC calls = %v, want message/send first", calls)
	}

	// The synthesized start result carries the launch response, so the
	// server-generated context id reaches the model to reuse for follow-ups.
	if text := events.PartsText(projectedTaskResult(t, h, testArcID, invokes[0].ID).Parts); !strings.Contains(text, "ctx-1") {
		t.Errorf("projected start result = %q, want it to carry the launch response's context id ctx-1", text)
	}
}

// The card fetch resolves the building actor's token once, and the launch RPC
// resolves the calling run's actor's: an agent cached across runs still calls
// as whoever is calling.
func TestA2AResolvesAuthPerCallActor(t *testing.T) {
	fx := newA2AFixture(t)
	secrets := testSecrets{
		"a2a_token":       "shared-token",
		"alice/a2a_token": "alice-token",
		"bob/a2a_token":   "bob-token",
	}
	alice := users.Actor{UserID: "alice", TenantID: "acme"}
	bob := users.Actor{UserID: "bob", TenantID: "acme"}
	llm := &scriptedLLM{replies: []*LLMResponse{toolCallReply("call_1", "remote/research", map[string]any{"args": map[string]any{"topic": "kubernetes"}}), finalReply("started")}}
	agent, err := NewAgentLoop(nil, a2aSourceOpt(t, users.ContextWithActor(context.Background(), alice), secrets, A2AConfig{
		Name: "remote", BaseURL: fx.server.URL, AuthKey: "a2a_token",
	}))
	if err != nil {
		t.Fatalf("NewAgentLoop: %v", err)
	}
	fx.mu.Lock()
	handshake := append([]string(nil), fx.auths...)
	fx.mu.Unlock()
	if len(handshake) == 0 || handshake[0] != "Bearer alice-token" {
		t.Errorf("card fetch auth = %v, want the building actor's alice-token first", handshake)
	}

	persistor := &fakePersistor{next: 1}
	h := userArcHistory(t)
	if err := agent.Run(users.ContextWithActor(context.Background(), bob), RunOptions{LLM: llm, SessionMedia: inmeminfra.NewMemMediaStore(), Persistor: persistor, History: h, ArcID: testArcID}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	fx.mu.Lock()
	defer fx.mu.Unlock()
	if n := len(fx.auths); n == 0 || fx.auths[n-1] != "Bearer bob-token" {
		t.Errorf("launch auth = %v, want the calling actor's bob-token last", fx.auths)
	}
}

// Cancel and ProvideInput address the remote task by the vendor ID the launch
// returned, not by ours.
func TestA2ACancelAndInputUseVendorID(t *testing.T) {
	fx := newA2AFixture(t)
	_ = &scriptedLLM{}
	agent, err := NewAgentLoop(nil, a2aSourceOpt(t, context.Background(), testSecrets{"fs_mcp_token": "secret-token", "a2a_token": "secret"}, A2AConfig{
		Name: "remote", BaseURL: fx.server.URL, AuthKey: "a2a_token", Headers: map[string]string{"X-Tenant": "acme"},
	}))
	if err != nil {
		t.Fatalf("NewAgentLoop: %v", err)
	}
	controller := agent.taskController
	if controller == nil {
		t.Fatal("the agent holds no task controller")
	}

	ref := common.TaskRef{SessionID: testSessionID, ID: "task-1"}
	launch, err := controller.Start(context.Background(), "research", ref,
		map[string]any{"contextId": "ctx-9", "args": map[string]any{"topic": "x"}})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if launch.ExternalRef != "srv-task-1" {
		t.Fatalf("launch external ref = %q, want srv-task-1", launch.ExternalRef)
	}

	fx.mu.Lock()
	start := fx.lastSend
	fx.mu.Unlock()
	if start["contextId"] != "ctx-9" {
		t.Errorf("start message contextId = %v, want the envelope's ctx-9", start["contextId"])
	}
	parts, _ := start["parts"].([]any)
	if len(parts) != 1 {
		t.Fatalf("start message parts = %v, want the one data part", start["parts"])
	}
	if data, _ := parts[0].(map[string]any)["data"].(map[string]any); data["topic"] != "x" || len(data) != 1 {
		t.Errorf("start message part = %v, want only the inner args, no contextId", parts[0])
	}

	// Cancel and input are addressed by the external ref the launch recorded.
	addr := common.TaskAddress{SessionID: testSessionID, ExternalRef: "srv-task-1"}
	if err := controller.Cancel(context.Background(), addr, "no longer needed"); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	if err := controller.ProvideInput(context.Background(), addr, "req-1", "kube-system"); err != nil {
		t.Fatalf("ProvideInput: %v", err)
	}

	fx.mu.Lock()
	defer fx.mu.Unlock()
	if fx.cancelID != "srv-task-1" {
		t.Errorf("tasks/cancel id = %q, want the vendor id srv-task-1", fx.cancelID)
	}
	if fx.lastSend["taskId"] != "srv-task-1" {
		t.Errorf("input message taskId = %v, want the vendor id", fx.lastSend["taskId"])
	}
	if _, ok := fx.lastSend["contextId"]; ok {
		t.Errorf("input message carried contextId=%v, want none: the vendor task id addresses the task", fx.lastSend["contextId"])
	}
	if fx.auth != "Bearer secret" || fx.tenant != "acme" {
		t.Errorf("RPC saw auth=%q tenant=%q, want the configured credentials", fx.auth, fx.tenant)
	}
}

// An unreachable agent fails the build rather than a run.
func TestA2AUnreachableFailsBuild(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	srv.Close()
	_ = &scriptedLLM{}
	_, err := A2ASource(context.Background(), testSecrets{"fs_mcp_token": "secret-token", "a2a_token": "secret"}, A2AConfig{
		Name: "down", BaseURL: srv.URL,
	}, nil)
	if err == nil || !strings.Contains(err.Error(), "fetch card") {
		t.Errorf("A2ASource error = %v, want the card fetch to fail the build", err)
	}
}

// A remote skill whose name a local task kind already took fails the build.
func TestA2ATaskNameCollisionFailsBuild(t *testing.T) {
	fx := newA2AFixture(t)
	local := common.NewTaskSetBuilder()
	if err := local.Add(common.Task{Name: "remote/research"}); err != nil {
		t.Fatalf("RegisterTask: %v", err)
	}
	_ = &scriptedLLM{}
	_, err := NewAgentLoop(nil, WithTasks(registryTasks(local), nil), a2aSourceOpt(t, context.Background(), testSecrets{"fs_mcp_token": "secret-token", "a2a_token": "secret"}, A2AConfig{Name: "remote", BaseURL: fx.server.URL}))
	if err == nil || !strings.Contains(err.Error(), "remote/research") {
		t.Errorf("NewAgentLoop error = %v, want the collision named", err)
	}
}
