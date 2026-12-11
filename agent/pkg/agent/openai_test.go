package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fillbrunn.ai/kube-agent/inmeminfra/pkg/inmeminfra"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	testArcID     = "arc-1"
	testSessionID = "session"
)

// testRef addresses the arc the fixtures build, the way everything that
// stores, locks or routes by arc is addressed.
func testRef() common.ArcRef { return common.ArcRef{SessionID: testSessionID, ArcID: testArcID} }

// testAgentID names the agent the fixtures run under, the way a work item
// would name it.
const testAgentID = "test-agent"

// newTestServer serves one canned response and captures the request that asked
// for it.
// capturedRequest mirrors the request fields the encoder tests assert on.
type capturedRequest struct {
	Stream        bool `json:"stream"`
	StreamOptions *struct {
		IncludeUsage bool `json:"include_usage"`
	} `json:"stream_options"`
	Messages []capturedMessage `json:"messages"`
	Tools    []capturedTool    `json:"tools"`
}

// capturedMessage and capturedTool decode the wire JSON of one request, so the
// tests assert on what the provider actually receives.
type capturedMessage struct {
	Role       string             `json:"role"`
	Content    any                `json:"content,omitempty"`
	ToolCalls  []capturedToolCall `json:"tool_calls,omitempty"`
	ToolCallID string             `json:"tool_call_id,omitempty"`
}

type capturedToolCall struct {
	ID       string `json:"id"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

type capturedTool struct {
	Function struct {
		Name string `json:"name"`
	} `json:"function"`
}

func newTestServer(t *testing.T, body string, captured *capturedRequest) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read request: %v", err)
		}
		if captured != nil {
			if err := json.Unmarshal(raw, captured); err != nil {
				t.Errorf("unmarshal request: %v", err)
			}
		}
		if strings.Contains(string(raw), `"stream":true`) {
			w.Header().Set("Content-Type", "text/event-stream")
		} else {
			w.Header().Set("Content-Type", "application/json")
		}
		io.WriteString(w, body)
	}))
	t.Cleanup(server.Close)
	return server
}

func newTestLLM(t *testing.T, server *httptest.Server) *OpenAIChat {
	t.Helper()
	return NewOpenAIChat("test-key", "gpt-5", inmeminfra.NewMemMediaStore(), WithBaseURL(server.URL))
}

// userArcHistory returns a history holding one arc and nothing else.
func userArcHistory(t *testing.T) *history.History {
	t.Helper()
	arc := testArcID
	actor := users.Actor{UserID: "alice", TenantID: "acme"}
	h, err := history.Replay([]*events.Event{{
		SessionID: testSessionID, ID: arc, Seq: 0, Timestamp: time.Unix(0, 0),
		Typ: events.UserMessageEventType, CorrelationID: &arc, Actor: actor,
		Payload: events.UserMessagePayload{Content: events.TextContent("how many pods are pending?"), Actor: actor},
	}})
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	return h
}

// projectLast projects the last arc of a history the way a run projects the
// arc it is working: default modes, no extra projection options.
func projectLast(t *testing.T, h *history.History) *history.ModelTranscript {
	t.Helper()
	transcript, err := h.Project(h.Arcs[len(h.Arcs)-1].ID, history.DefaultModes(), history.ProjectionOptions{})
	if err != nil {
		t.Fatalf("project: %v", err)
	}
	return transcript
}

func collectTokens() (*[]string, common.Sink[Token]) {
	var tokens []string
	return &tokens, common.SinkFromFunc(func(_ context.Context, toks ...Token) {
		for _, tok := range toks {
			tokens = append(tokens, tok.Content)
		}
	})
}

func TestStreamResponseYieldsTokensAndReply(t *testing.T) {
	stream := strings.Join([]string{
		`data: {"id":"chatcmpl-9","model":"gpt-5","choices":[{"delta":{"role":"assistant","content":"Checking"}}]}`,
		`data: {"id":"chatcmpl-9","choices":[{"delta":{"content":" pods"}}]}`,
		`data: {"id":"chatcmpl-9","choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_abc","type":"function","function":{"name":"list_pods","arguments":"{\"namespace\":"}}]}}]}`,
		`data: {"id":"chatcmpl-9","choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"kube-system\"}"}}]}}]}`,
		`data: {"id":"chatcmpl-9","choices":[{"delta":{},"finish_reason":"tool_calls"}]}`,
		`data: {"id":"chatcmpl-9","choices":[],"usage":{"prompt_tokens":120,"completion_tokens":18,"prompt_tokens_details":{"cached_tokens":64}}}`,
		"data: [DONE]",
		"",
	}, "\n\n")

	llm := newTestLLM(t, newTestServer(t, stream, nil))
	tokens, tokSink := collectTokens()

	response, err := llm.StreamResponse(context.Background(), projectLast(t, userArcHistory(t)), &LLMOptions{}, tokSink)
	if err != nil {
		t.Fatalf("StreamResponse: %v", err)
	}

	if got := strings.Join(*tokens, "|"); got != "Checking| pods" {
		t.Errorf("tokens = %q, want %q", got, "Checking| pods")
	}
	if response.Content != "Checking pods" {
		t.Errorf("content = %q, want %q", response.Content, "Checking pods")
	}
	if response.VendorID == nil || *response.VendorID != "chatcmpl-9" {
		t.Errorf("vendor ID = %v, want chatcmpl-9", response.VendorID)
	}
	if response.ModelID != "gpt-5" {
		t.Errorf("model = %q, want gpt-5", response.ModelID)
	}

	if len(response.ToolCalls) != 1 {
		t.Fatalf("requested %d calls, want 1", len(response.ToolCalls))
	}
	call := response.ToolCalls[0]
	if call.VendorID != "call_abc" || call.ToolName != "list_pods" {
		t.Errorf("call = %+v, want the list_pods call issued as call_abc", call)
	}
	args, ok := call.Args.(map[string]any)
	if !ok || args["namespace"] != "kube-system" {
		t.Errorf("args = %#v, want namespace kube-system", call.Args)
	}

	want := events.TokenUsage{Input: 120, CachedInput: 64, Output: 18}
	if response.Usage == nil || *response.Usage != want {
		t.Errorf("usage = %+v, want %+v", response.Usage, want)
	}
}

// A stream reports nothing about its cost unless the request asks for it.
func TestStreamAsksForUsage(t *testing.T) {
	var captured capturedRequest
	stream := "data: [DONE]\n\n"
	llm := newTestLLM(t, newTestServer(t, stream, &captured))
	_, tokSink := collectTokens()

	if _, err := llm.StreamResponse(context.Background(), projectLast(t, userArcHistory(t)), &LLMOptions{}, tokSink); err != nil {
		t.Fatalf("StreamResponse: %v", err)
	}
	if captured.StreamOptions == nil || !captured.StreamOptions.IncludeUsage {
		t.Errorf("stream options = %+v, want usage included", captured.StreamOptions)
	}
}

// An endpoint that reports no usage leaves it unrecorded, because a zero in
// the log has to mean a measured zero.
func TestUnreportedUsageStaysNil(t *testing.T) {
	body := `{"id":"chatcmpl-3","model":"gpt-5","choices":[{"message":{"content":"two"},"finish_reason":"stop"}]}`
	llm := newTestLLM(t, newTestServer(t, body, nil))

	response, err := llm.Response(context.Background(), projectLast(t, userArcHistory(t)), &LLMOptions{})
	if err != nil {
		t.Fatalf("Response: %v", err)
	}
	if response.Usage != nil {
		t.Errorf("usage = %+v, want nil", response.Usage)
	}
}

func TestResponseEncodesPromptAndTools(t *testing.T) {
	registry := ToolRegistry{tools: map[string]registeredTool{}}
	if err := registry.RegisterTool(&mcp.Tool{
		Name:        "list_pods",
		Description: "list pods in a namespace",
		InputSchema: map[string]any{"type": "object"},
	}, nil); err != nil {
		t.Fatalf("register: %v", err)
	}

	var captured capturedRequest
	body := `{"id":"chatcmpl-1","model":"gpt-5","choices":[{"message":{"content":"two"},"finish_reason":"stop"}],` +
		`"usage":{"prompt_tokens":80,"completion_tokens":3,"prompt_tokens_details":{"cached_tokens":0}}}`
	llm := newTestLLM(t, newTestServer(t, body, &captured))

	opts := &LLMOptions{SystemPrompt: "you are a cluster operator", Tools: &registry}
	response, err := llm.Response(context.Background(), projectLast(t, userArcHistory(t)), opts)
	if err != nil {
		t.Fatalf("Response: %v", err)
	}

	if captured.Stream {
		t.Error("Response asked for a stream")
	}
	if len(captured.Messages) != 2 {
		t.Fatalf("sent %d messages, want 2", len(captured.Messages))
	}
	if captured.Messages[0].Role != openAIRoleSystem || captured.Messages[0].Content.(string) != opts.SystemPrompt {
		t.Errorf("first message = %+v, want the system prompt", captured.Messages[0])
	}
	if captured.Messages[1].Role != openAIRoleUser {
		t.Errorf("second message role = %q, want user", captured.Messages[1].Role)
	}
	if len(captured.Tools) != 1 || captured.Tools[0].Function.Name != "list_pods" {
		t.Errorf("tools = %+v, want the list_pods function", captured.Tools)
	}
	if response.Content != "two" || len(response.ToolCalls) != 0 {
		t.Errorf("response = %+v, want the answer two and no calls", response)
	}
	if want := (events.TokenUsage{Input: 80, Output: 3}); response.Usage == nil || *response.Usage != want {
		t.Errorf("usage = %+v, want %+v", response.Usage, want)
	}
}

// A call the model already issued has to come back to it under the identifier
// it issued, and with its result attached to that identifier.
func TestEncodePairsCallsUnderVendorIDs(t *testing.T) {
	arc := testArcID
	at := time.Unix(0, 0)
	actor := users.Actor{UserID: "alice", TenantID: "acme"}
	h, err := history.Replay([]*events.Event{
		{
			SessionID: "session", ID: arc, Seq: 0, Timestamp: at,
			Typ: events.UserMessageEventType, CorrelationID: &arc, Actor: actor,
			Payload: events.UserMessagePayload{Content: events.TextContent("how many pods are pending?"), Actor: actor},
		},
		{
			SessionID: "session", ID: "msg-1", Seq: 1, Timestamp: at,
			Typ: events.AssistantMessageEventType, CorrelationID: &arc,
			Payload: events.AssistantMessagePayload{ModelID: "gpt-5", Content: "let me look"},
		},
		{
			SessionID: "session", ID: "tc-1", Seq: 2, Timestamp: at,
			Typ: events.ToolCallEventType, CorrelationID: &arc,
			Payload: events.ToolCallPayload{
				MessageID: "msg-1", VendorID: "call_abc", ToolName: "list_pods",
				Args: map[string]any{"namespace": "kube-system"},
			},
		},
		{
			SessionID: "session", ID: "tr-1", Seq: 3, Timestamp: at,
			Typ: events.ToolResultEventType, CorrelationID: &arc,
			Payload: events.ToolResultPayload{CausationID: "tc-1", Result: "2 pending"},
		},
	})
	if err != nil {
		t.Fatalf("replay: %v", err)
	}

	var captured capturedRequest
	body := `{"id":"chatcmpl-2","model":"gpt-5","choices":[{"message":{"content":"two"},"finish_reason":"stop"}]}`
	llm := newTestLLM(t, newTestServer(t, body, &captured))

	if _, err := llm.Response(context.Background(), projectLast(t, h), &LLMOptions{}); err != nil {
		t.Fatalf("Response: %v", err)
	}

	if len(captured.Messages) != 3 {
		t.Fatalf("sent %d messages, want user, assistant and tool", len(captured.Messages))
	}
	assistant := captured.Messages[1]
	if len(assistant.ToolCalls) != 1 || assistant.ToolCalls[0].ID != "call_abc" {
		t.Fatalf("assistant tool calls = %+v, want the call under call_abc", assistant.ToolCalls)
	}
	if assistant.ToolCalls[0].Function.Arguments != `{"namespace":"kube-system"}` {
		t.Errorf("arguments = %q", assistant.ToolCalls[0].Function.Arguments)
	}
	result := captured.Messages[2]
	if result.Role != openAIRoleTool || result.ToolCallID != "call_abc" {
		t.Errorf("result message = %+v, want a tool message keyed by call_abc", result)
	}
}

// taskAskHistory returns a history whose last arc was opened by a task's ask,
// so a request against it carries the ask's opening message.
func taskAskHistory(t *testing.T) *history.History {
	t.Helper()
	arc := testArcID
	askArc := "arc-ask"
	actor := users.Actor{UserID: "alice", TenantID: "acme"}
	at := time.Unix(0, 0)
	h, err := history.Replay([]*events.Event{
		{
			SessionID: testSessionID, ID: arc, Seq: 0, Timestamp: at,
			Typ: events.UserMessageEventType, CorrelationID: &arc, Actor: actor,
			Payload: events.UserMessagePayload{Content: events.TextContent("audit the cluster"), Actor: actor},
		},
		{
			SessionID: testSessionID, ID: "task-1", Seq: 1, Timestamp: at,
			Typ: events.AsyncTaskInvokeEventType, CorrelationID: &arc, Actor: actor,
			Payload: events.AsyncTaskInvokePayload{TaskName: "auditor", Actor: actor},
		},
		{
			SessionID: testSessionID, ID: "ask-1", Seq: 2, Timestamp: at,
			Typ: events.AsyncTaskInputRequestedEventType, CorrelationID: &askArc, Actor: actor,
			Payload: events.AsyncTaskInputRequestedPayload{CausationID: "task-1", Message: "which namespace?", LLMVisibility: events.LLMVisibilityAsMessage},
		},
	})
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	return h
}

// taskOpening returns the message that carries the ask arc's opening content.
func taskOpening(captured *capturedRequest) *capturedMessage {
	for i := range captured.Messages {
		m := &captured.Messages[i]
		if m.Content != nil && strings.Contains(m.Content.(string), "asks a question") {
			return m
		}
	}
	return nil
}

// A task-opened arc's opening message is not the user speaking, so a provider
// with an operator role can carry it as one. By default it goes out as user,
// which every provider accepts.
func TestEncodeCarriesATaskArcUnderTheConfiguredRole(t *testing.T) {
	body := `{"id":"chatcmpl-3","model":"gpt-5","choices":[{"message":{"content":"ok"},"finish_reason":"stop"}]}`
	h := taskAskHistory(t)

	var captured capturedRequest
	captureServer := newTestServer(t, body, &captured)
	def := NewOpenAIChat("test-key", "gpt-5", inmeminfra.NewMemMediaStore(), WithBaseURL(captureServer.URL))
	if _, err := def.Response(context.Background(), projectLast(t, h), &LLMOptions{}); err != nil {
		t.Fatalf("default Response: %v", err)
	}
	opening := taskOpening(&captured)
	if opening == nil {
		t.Fatalf("no message carries the ask's opening content in %+v", captured.Messages)
	}
	if opening.Role != openAIRoleUser {
		t.Errorf("default task arc role = %q, want user", opening.Role)
	}
	if !strings.Contains(opening.Content.(string), "[background task, not the user") {
		t.Errorf("task arc content = %q, want the background-task header", opening.Content.(string))
	}

	captured = capturedRequest{}
	captureServer = newTestServer(t, body, &captured)
	dev := NewOpenAIChat("test-key", "gpt-5", inmeminfra.NewMemMediaStore(), WithBaseURL(captureServer.URL), WithTaskRole(openAIRoleDeveloper))
	if _, err := dev.Response(context.Background(), projectLast(t, h), &LLMOptions{}); err != nil {
		t.Fatalf("developer Response: %v", err)
	}
	opening = taskOpening(&captured)
	if opening == nil {
		t.Fatalf("no message carries the ask's opening content in %+v", captured.Messages)
	}
	if opening.Role != openAIRoleDeveloper {
		t.Errorf("configured task arc role = %q, want developer", opening.Role)
	}
}

// taskReportHistory returns a history whose last arc was opened by a task's
// AsMessage result, so a request against it carries the report as a synthetic
// poll_task_state call and its result.
func taskReportHistory(t *testing.T) *history.History {
	t.Helper()
	arc := testArcID
	resultArc := "arc-result"
	actor := users.Actor{UserID: "alice", TenantID: "acme"}
	at := time.Unix(0, 0)
	h, err := history.Replay([]*events.Event{
		{
			SessionID: testSessionID, ID: arc, Seq: 0, Timestamp: at,
			Typ: events.UserMessageEventType, CorrelationID: &arc, Actor: actor,
			Payload: events.UserMessagePayload{Content: events.TextContent("audit the cluster"), Actor: actor},
		},
		{
			SessionID: testSessionID, ID: "task-1", Seq: 1, Timestamp: at,
			Typ: events.AsyncTaskInvokeEventType, CorrelationID: &arc, Actor: actor,
			Payload: events.AsyncTaskInvokePayload{TaskName: "auditor", Actor: actor},
		},
		{
			SessionID: testSessionID, ID: "result-1", Seq: 2, Timestamp: at,
			Typ: events.AsyncTaskResultEventType, CorrelationID: &resultArc, Actor: actor,
			Payload: events.AsyncTaskResultPayload{CausationID: "task-1", Result: "3 findings", Outcome: events.AsyncTaskOutcomeSuccess, LLMVisibility: events.LLMVisibilityAsMessage},
		},
	})
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	return h
}

// A pushed task report is not the user speaking, so it goes out as the result
// of a synthetic poll_task_state call: an assistant message carrying the call
// under a derived ID, then a tool message answering that same ID. The report
// rides as the tool result, the channel a model reads as data rather than
// instruction.
func TestEncodeRendersAPushedTaskReportAsAPollCallAndResult(t *testing.T) {
	body := `{"id":"chatcmpl-4","model":"gpt-5","choices":[{"message":{"content":"ok"},"finish_reason":"stop"}]}`
	h := taskReportHistory(t)

	var captured capturedRequest
	captureServer := newTestServer(t, body, &captured)
	def := NewOpenAIChat("test-key", "gpt-5", inmeminfra.NewMemMediaStore(), WithBaseURL(captureServer.URL))
	if _, err := def.Response(context.Background(), projectLast(t, h), &LLMOptions{}); err != nil {
		t.Fatalf("Response: %v", err)
	}

	var call *capturedToolCall
	for i := range captured.Messages {
		m := &captured.Messages[i]
		if m.Role != openAIRoleAssistant {
			continue
		}
		for j := range m.ToolCalls {
			if m.ToolCalls[j].Function.Name == events.PollTaskStateToolName {
				call = &m.ToolCalls[j]
			}
		}
	}
	if call == nil {
		t.Fatalf("no poll_task_state call in %+v", captured.Messages)
	}
	if call.ID == "" {
		t.Error("the synthetic call carries no ID")
	}
	var result *capturedMessage
	for i := range captured.Messages {
		m := &captured.Messages[i]
		if m.Role == openAIRoleTool && m.ToolCallID == call.ID {
			result = &captured.Messages[i]
		}
	}
	if result == nil {
		t.Fatalf("no tool message answers the synthetic call %s in %+v", call.ID, captured.Messages)
	}
	if !strings.Contains(result.Content.(string), "returned results)\n3 findings") {
		t.Errorf("tool result content = %q, want the report text", result.Content.(string))
	}
}

// The model's capabilities choose where activated deferred tools go: a model
// with a native additional-tools channel keeps them in a separate list, any
// other model gets them appended to the single list.
func TestSplitRequestToolsSplitsOnTheAdditionalToolsCapability(t *testing.T) {
	set := toolList{
		{Name: "top", Description: "always offered", InputSchema: map[string]any{"type": "object"}},
		MarkDeferredTool(&mcp.Tool{Name: "extra", Description: "held back", InputSchema: map[string]any{"type": "object"}}, DeferredMetaActivated),
	}
	top, deferred := splitRequestTools(set, Capabilities{AdditionalTools: new(true)})
	if len(top) != 1 || top[0].Name != "top" {
		t.Errorf("top = %v, want only the top-level tool", mcpToolNames(top))
	}
	if len(deferred) != 1 || deferred[0].Name != "extra" {
		t.Errorf("deferred = %v, want the activated deferred tool", mcpToolNames(deferred))
	}
	top, deferred = splitRequestTools(set, Capabilities{})
	if len(deferred) != 0 || len(top) != 2 {
		t.Errorf("without the capability: top = %v, deferred = %v, want both appended and none separate", mcpToolNames(top), mcpToolNames(deferred))
	}
}

func mcpToolNames(tools []*mcp.Tool) []string {
	names := make([]string, 0, len(tools))
	for _, tool := range tools {
		names = append(names, tool.Name)
	}
	return names
}


// A role the API does not define is refused at configuration time, not as a
// 400 on the first request.
func TestWithTaskRoleRefusesAnUnknownRole(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("WithTaskRole accepted a role OpenAI does not define")
		}
	}()
	NewOpenAIChat("test-key", "gpt-5", inmeminfra.NewMemMediaStore(), WithTaskRole("bogus"))
}

// A final length stop is a context-budget signal: the partial reply comes
// back non-nil alongside a *ContextOverflowError, so the caller records what
// the model did say and still recognises the budget. An output-limit stop
// such as max_tokens never is: the reply returns with no error at all.
func TestLengthStopReturnsPartialReplyWithOverflow(t *testing.T) {
	body := `{"id":"c1","model":"gpt-5","choices":[{"message":{"content":"partial"},"finish_reason":"length"}]}`
	llm := newTestLLM(t, newTestServer(t, body, nil))
	response, err := llm.Response(context.Background(), projectLast(t, userArcHistory(t)), &LLMOptions{})
	var overflow *ContextOverflowError
	if !errors.As(err, &overflow) {
		t.Fatalf("error is %T (%v), want *ContextOverflowError", err, err)
	}
	if overflow.StopReason != "length" {
		t.Errorf("StopReason = %q, want %q", overflow.StopReason, "length")
	}
	if response == nil || response.Content != "partial" || response.StopReason != "length" {
		t.Errorf("response = %+v, want the partial reply carrying its stop reason", response)
	}

	body = `{"id":"c1","model":"gpt-5","choices":[{"message":{"content":"two"},"finish_reason":"max_tokens"}]}`
	llm = newTestLLM(t, newTestServer(t, body, nil))
	response, err = llm.Response(context.Background(), projectLast(t, userArcHistory(t)), &LLMOptions{})
	if err != nil {
		t.Fatalf("an output-limit stop is not an overflow: %v", err)
	}
	if response.StopReason != "max_tokens" {
		t.Errorf("StopReason = %q, want %q", response.StopReason, "max_tokens")
	}
}

// An over-budget rejection decodes into a *ContextOverflowError carrying the
// status and the error object's type, code and message — typed, and still
// unwrapping to the provider's plain *LLMError.
func TestErrorResponseIsTyped(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		io.WriteString(w, `{"error":{"message":"This model's maximum context length is 32000 tokens","type":"invalid_request_error","code":"context_length_exceeded"}}`)
	}))
	t.Cleanup(server.Close)
	llm := NewOpenAIChat("k", "gpt-5", inmeminfra.NewMemMediaStore(), WithBaseURL(server.URL))

	_, err := llm.Response(context.Background(), projectLast(t, userArcHistory(t)), &LLMOptions{})
	var overflow *ContextOverflowError
	if !errors.As(err, &overflow) {
		t.Fatalf("error is %T (%v), want *ContextOverflowError", err, err)
	}
	if overflow.Status != 400 || overflow.Code != "context_length_exceeded" || overflow.Type != "invalid_request_error" {
		t.Errorf("ContextOverflowError = %+v", &overflow.LLMError)
	}
	var lerr *LLMError
	if !errors.As(err, &lerr) {
		t.Errorf("the overflow does not unwrap to *LLMError: %v", err)
	}
}

// A rejection that is not over budget stays a plain *LLMError: the vendor's
// classification never rewrites an unrelated complaint.
func TestNonOverflowErrorStaysPlain(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		io.WriteString(w, `{"error":{"message":"some other complaint","type":"invalid_request_error","code":"bad_request"}}`)
	}))
	t.Cleanup(server.Close)
	llm := NewOpenAIChat("k", "gpt-5", inmeminfra.NewMemMediaStore(), WithBaseURL(server.URL))

	_, err := llm.Response(context.Background(), projectLast(t, userArcHistory(t)), &LLMOptions{})
	var lerr *LLMError
	if !errors.As(err, &lerr) {
		t.Fatalf("error is %T (%v), want *LLMError", err, err)
	}
	var overflow *ContextOverflowError
	if errors.As(err, &overflow) {
		t.Errorf("a non-overflow rejection was classified as one: %v", overflow)
	}
}

// An error object inside an otherwise-200 stream is a typed overflow too,
// with the status the stream carried.
func TestStreamErrorObjectIsTyped(t *testing.T) {
	body := "data: {\"error\":{\"message\":\"prompt is too long\",\"type\":\"invalid_request_error\",\"code\":\"context_length_exceeded\"}}\n\n" +
		"data: [DONE]\n\n"
	llm := newTestLLM(t, newTestServer(t, body, nil))
	_, tokSink := collectTokens()
	_, err := llm.StreamResponse(context.Background(), projectLast(t, userArcHistory(t)), &LLMOptions{}, tokSink)
	var overflow *ContextOverflowError
	if !errors.As(err, &overflow) {
		t.Fatalf("error is %T (%v), want *ContextOverflowError", err, err)
	}
	if overflow.Code != "context_length_exceeded" || overflow.Status != 200 {
		t.Errorf("ContextOverflowError = %+v, want the in-stream code with status 200", &overflow.LLMError)
	}
}

// The vendor classifies where the provider's own fields are read: a context
// code, a 413, a message pattern where no code exists, or an error object
// inside a 200 stream come back as a *ContextOverflowError — never from the
// status alone. A final length stop is classified where the reply is built,
// not from an error (see TestLengthStopReturnsPartialReplyWithOverflow), and a
// non-overflow error crosses unchanged.
func TestAsOverflow(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"the context code", &LLMError{Status: 400, Type: "invalid_request_error", Code: "context_length_exceeded", Message: "too long"}, true},
		{"a 413", &LLMError{Status: 413, Message: "request entity too large"}, true},
		{"a message pattern, no code", &LLMError{Status: 400, Message: "prompt is too long for this model"}, true},
		{"an in-stream error object", &LLMError{Status: 200, Code: "context_length_exceeded", Message: "x"}, true},
		{"the status alone is not enough", &LLMError{Status: 400, Message: "some other complaint"}, false},
		{"an unrelated error", errors.New("connection reset"), false},
	}
	for _, c := range cases {
		got := asOverflow(c.err)
		if (got != nil) != c.want {
			t.Errorf("%s: asOverflow = %v, want overflow %v", c.name, got, c.want)
		}
		if !c.want && overflowOr(c.err) != c.err {
			t.Errorf("%s: overflowOr rewrote a non-overflow error to %v", c.name, overflowOr(c.err))
		}
	}
}

// The compactor's summary call goes through the ordinary Response with the
// compaction prompt: the request carries the transcript's messages and no
// tools.
func TestSummaryCallSendsNoTools(t *testing.T) {
	var captured capturedRequest
	body := `{"id":"c1","model":"gpt-5","choices":[{"message":{"content":"SUMMARY"},"finish_reason":"stop"}]}`
	llm := newTestLLM(t, newTestServer(t, body, &captured))
	transcript := history.ModelTranscript{Messages: []history.ModelMessage{
		history.ModelTextMessage{MessageRole: history.ModelRoleUser, Parts: events.TextContent("what happened?")},
	}}
	response, err := llm.Response(context.Background(), &transcript, &LLMOptions{SystemPrompt: "summarise"})
	if err != nil {
		t.Fatalf("Response: %v", err)
	}
	if response.Content != "SUMMARY" {
		t.Errorf("content = %q, want SUMMARY", response.Content)
	}
	if len(captured.Tools) != 0 {
		t.Errorf("tools = %d, want none on a summarising call", len(captured.Tools))
	}
	if len(captured.Messages) != 2 || captured.Messages[0].Role != "system" || captured.Messages[0].Content == nil || captured.Messages[0].Content.(string) != "summarise" {
		t.Errorf("messages = %+v, want the system prompt then the transcript", captured.Messages)
	}
}

// The provider compaction method goes to the compaction endpoint: the request
// carries the transcript's messages, no tools and no system prompt, and the
// endpoint's text answer comes back as the reply.
func TestCompactTranscriptPostsToTheCompactionEndpoint(t *testing.T) {
	var gotPath string
	var captured capturedRequest
	body := `{"id":"c1","model":"gpt-5","choices":[{"message":{"content":"COMPACTED"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":5}}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read request: %v", err)
		}
		if err := json.Unmarshal(raw, &captured); err != nil {
			t.Errorf("unmarshal request: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, body)
	}))
	t.Cleanup(server.Close)
	llm := newTestLLM(t, server)

	transcript := history.ModelTranscript{Messages: []history.ModelMessage{
		history.ModelTextMessage{MessageRole: history.ModelRoleUser, Parts: events.TextContent("what happened?")},
	}}
	response, err := llm.CompactTranscript(context.Background(), transcript)
	if err != nil {
		t.Fatalf("CompactTranscript: %v", err)
	}
	if gotPath != "/compactions" {
		t.Errorf("path = %q, want /compactions", gotPath)
	}
	if response.Content != "COMPACTED" {
		t.Errorf("content = %q, want COMPACTED", response.Content)
	}
	if response.Usage == nil || response.Usage.Input != 10 || response.Usage.Output != 5 {
		t.Errorf("usage = %+v, want the endpoint's usage carried through", response.Usage)
	}
	if len(captured.Tools) != 0 {
		t.Errorf("tools = %d, want none on a compaction call", len(captured.Tools))
	}
	if captured.Stream {
		t.Error("the compaction request was streamed")
	}
	if len(captured.Messages) != 1 || captured.Messages[0].Role != "user" {
		t.Errorf("messages = %+v, want only the transcript's message, no system prompt", captured.Messages)
	}
}
