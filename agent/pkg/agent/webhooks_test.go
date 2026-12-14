package agent

import (
	"context"
	"fillbrunn.ai/kube-agent/inmeminfra/pkg/inmeminfra"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

// webhookRequest is one request a test server received.
type webhookRequest struct {
	event   string
	id      string
	attempt string
	ts      string
	sig     string
	body    []byte
}

// newWebhookServer records every request and answers through respond, which
// sees the 1-based attempt number.
func newWebhookServer(t *testing.T, respond func(attempt int, req webhookRequest, w http.ResponseWriter) (int, string)) (*httptest.Server, func() []webhookRequest) {
	t.Helper()
	var mu sync.Mutex
	var reqs []webhookRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		wr := webhookRequest{
			event:   r.Header.Get("X-Webhook-Event"),
			id:      r.Header.Get("X-Webhook-ID"),
			attempt: r.Header.Get("X-Webhook-Attempt"),
			ts:      r.Header.Get("X-Webhook-Timestamp"),
			sig:     r.Header.Get("X-Webhook-Signature"),
			body:    body,
		}
		mu.Lock()
		reqs = append(reqs, wr)
		n := len(reqs)
		mu.Unlock()
		status, respBody := respond(n, wr, w)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		fmt.Fprint(w, respBody)
	}))
	t.Cleanup(srv.Close)
	return srv, func() []webhookRequest {
		mu.Lock()
		defer mu.Unlock()
		return append([]webhookRequest(nil), reqs...)
	}
}

// fastDelivery keeps retries quick in tests.
func fastDelivery(url string) DeliveryConfig {
	return DeliveryConfig{URL: url, MaxRetries: -1, BackoffMin: time.Millisecond, BackoffMax: 5 * time.Millisecond}
}

func closeWebhooks(t *testing.T, w *Webhooks) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := w.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func webhookAgent(t *testing.T, invoked *bool, opts ...AgentOption) (*AgentLoop, LLM) {
	t.Helper()
	registry := registryWith(t, "delete_pod", func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		*invoked = true
		return textResult("deleted"), nil
	})
	llm := &scriptedLLM{replies: []*LLMResponse{
		toolCallReply("call_1", "delete_pod", map[string]any{"name": "web-1"}),
		finalReply("not deleting anything"),
	}}
	agent, err := NewAgentLoop(&AgentConfig{}, append([]AgentOption{WithTools(regTools(t, registry))}, opts...)...)
	if err != nil {
		t.Fatalf("NewAgentLoop: %v", err)
	}
	return agent, llm
}

func runWebhookAgent(t *testing.T, agent *AgentLoop, llm LLM) (*fakePersistor, *history.History) {
	t.Helper()
	persistor := &fakePersistor{next: 1}
	h := userArcHistory(t)
	if err := agent.Run(context.Background(), RunOptions{LLM: llm, SessionMedia: inmeminfra.NewMemMediaStore(), Persistor: persistor, History: h, ArcID: testArcID}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	return persistor, h
}

// A sync tool_call.before webhook decides inline: its reply body decodes into
// ToolCallEffects and blocks the call.
func TestSyncWebhookDecidesBlock(t *testing.T) {
	srv, reqs := newWebhookServer(t, func(_ int, _ webhookRequest, _ http.ResponseWriter) (int, string) {
		return 200, `{"Block":{"Message":"nope"}}`
	})
	w, err := NewWebhooks(WebhookConfig{
		DeliveryConfig: DeliveryConfig{URL: srv.URL, MaxRetries: -1},
		AllowInsecure:  true,
	})
	if err != nil {
		t.Fatalf("NewWebhooks: %v", err)
	}
	invoked := false
	agent, llm := webhookAgent(t, &invoked, WithWebhooks(w))
	persistor, h := runWebhookAgent(t, agent, llm)
	closeWebhooks(t, w)

	if invoked {
		t.Error("the blocked tool ran")
	}
	blocked := persistedOfType(persistor, events.GuardrailBlockedEventType)
	if len(blocked) != 1 {
		t.Fatalf("persisted %d GUARDRAIL_BLOCKED events, want 1", len(blocked))
	}
	if got := blocked[0].Payload.(events.GuardrailBlockedPayload); got.Message != "nope" {
		t.Errorf("block message = %q, want the webhook's", got.Message)
	}
	if h.Arcs[0].Responses[0].ToolCalls[0].Status != history.ToolCallStatusBlocked {
		t.Errorf("call status = %s, want BLOCKED", h.Arcs[0].Responses[0].ToolCalls[0].Status)
	}
	// The decision event was delivered synchronously: the server saw it
	// before the run ended.
	seen := false
	for _, r := range reqs() {
		if r.event == "tool_call.before" {
			seen = true
		}
	}
	if !seen {
		t.Error("server never saw tool_call.before")
	}
}

// A failing sync Before* webhook fails closed by default: the call settles as
// an error and never runs.
func TestSyncWebhookFailClosed(t *testing.T) {
	good, _ := newWebhookServer(t, func(_ int, _ webhookRequest, _ http.ResponseWriter) (int, string) {
		return 200, ""
	})
	bad, _ := newWebhookServer(t, func(_ int, _ webhookRequest, _ http.ResponseWriter) (int, string) {
		return 500, "down"
	})
	w, err := NewWebhooks(WebhookConfig{
		DeliveryConfig: DeliveryConfig{URL: good.URL, MaxRetries: -1},
		Events:         map[WebhookEvent]DeliveryConfig{EventToolCallBefore: {URL: bad.URL}},
		AllowInsecure:  true,
	})
	if err != nil {
		t.Fatalf("NewWebhooks: %v", err)
	}
	invoked := false
	agent, llm := webhookAgent(t, &invoked, WithWebhooks(w))
	persistor, _ := runWebhookAgent(t, agent, llm)
	closeWebhooks(t, w)

	if invoked {
		t.Error("the tool ran despite the failing webhook")
	}
	results := persistedOfType(persistor, events.ToolResultEventType)
	if len(results) != 1 {
		t.Fatalf("persisted %d TOOL_RESULT events, want 1", len(results))
	}
	pl := results[0].Payload.(events.ToolResultPayload)
	if !pl.IsError || !strings.Contains(fmt.Sprint(pl.Result), "tool_call.before webhook failed") {
		t.Errorf("tool result = %+v, want an error naming the webhook", pl)
	}
}

// FailOpen lets the step proceed when the sync webhook fails.
func TestSyncWebhookFailOpen(t *testing.T) {
	good, _ := newWebhookServer(t, func(_ int, _ webhookRequest, _ http.ResponseWriter) (int, string) {
		return 200, ""
	})
	bad, _ := newWebhookServer(t, func(_ int, _ webhookRequest, _ http.ResponseWriter) (int, string) {
		return 500, "down"
	})
	w, err := NewWebhooks(WebhookConfig{
		DeliveryConfig: DeliveryConfig{URL: good.URL, MaxRetries: -1},
		Events:         map[WebhookEvent]DeliveryConfig{EventToolCallBefore: {URL: bad.URL, FailPolicy: FailOpen}},
		AllowInsecure:  true,
	})
	if err != nil {
		t.Fatalf("NewWebhooks: %v", err)
	}
	invoked := false
	agent, llm := webhookAgent(t, &invoked, WithWebhooks(w))
	_, h := runWebhookAgent(t, agent, llm)
	closeWebhooks(t, w)

	if !invoked {
		t.Error("the tool did not run under fail-open")
	}
	if h.Arcs[0].Status() != history.ArcStatusDone {
		t.Errorf("arc = %s, want DONE", h.Arcs[0].Status())
	}
}

// There is no stacking: WithWebhooks replaces the hook set, so the webhook's
// reply decides and a local hook set earlier is not consulted.
func TestWebhooksReplaceLocalHooks(t *testing.T) {
	srv, reqs := newWebhookServer(t, func(_ int, _ webhookRequest, _ http.ResponseWriter) (int, string) {
		return 200, `{"Block":{"Message":"webhook says no"}}`
	})
	w, err := NewWebhooks(WebhookConfig{
		DeliveryConfig: DeliveryConfig{URL: srv.URL, MaxRetries: -1},
		AllowInsecure:  true,
	})
	if err != nil {
		t.Fatalf("NewWebhooks: %v", err)
	}
	invoked := false
	agent, llm := webhookAgent(t, &invoked,
		WithHooks(Hooks{
			BeforeToolCall: func(context.Context, ToolCallView) (ToolCallEffects, error) {
				return ToolCallEffects{}, nil // would allow; must not be consulted
			},
		}),
		WithWebhooks(w),
	)
	persistor, _ := runWebhookAgent(t, agent, llm)
	closeWebhooks(t, w)

	if invoked {
		t.Error("the blocked tool ran")
	}
	blocked := persistedOfType(persistor, events.GuardrailBlockedEventType)
	if len(blocked) != 1 || blocked[0].Payload.(events.GuardrailBlockedPayload).Message != "webhook says no" {
		t.Fatalf("blocked = %v, want the webhook's message", blocked)
	}
	seen := false
	for _, r := range reqs() {
		if r.event == "tool_call.before" {
			seen = true
		}
	}
	if !seen {
		t.Error("webhook was not called")
	}
}

// An async Before* webhook is notification-only: the call runs and the
// receiver gets the event.
func TestAsyncBeforeIsPassThrough(t *testing.T) {
	srv, reqs := newWebhookServer(t, func(_ int, _ webhookRequest, _ http.ResponseWriter) (int, string) {
		return 200, `{"Block":{"Message":"ignored, this is async"}}`
	})
	w, err := NewWebhooks(WebhookConfig{
		DeliveryConfig: DeliveryConfig{URL: srv.URL, MaxRetries: -1},
		Events:         map[WebhookEvent]DeliveryConfig{EventToolCallBefore: {Mode: DeliveryAsync}},
		AllowInsecure:  true,
	})
	if err != nil {
		t.Fatalf("NewWebhooks: %v", err)
	}
	invoked := false
	agent, llm := webhookAgent(t, &invoked, WithWebhooks(w))
	_, h := runWebhookAgent(t, agent, llm)
	closeWebhooks(t, w)

	if !invoked {
		t.Error("the call did not run under an async before webhook")
	}
	if h.Arcs[0].Status() != history.ArcStatusDone {
		t.Errorf("arc = %s, want DONE", h.Arcs[0].Status())
	}
	seen := false
	for _, r := range reqs() {
		if r.event == "tool_call.before" {
			seen = true
		}
	}
	if !seen {
		t.Error("webhook was not notified of tool_call.before")
	}
}

// A failing sync info-hook webhook only logs: a hook that returns nothing can
// never fail the run, and neither can its webhook.
func TestSyncInfoHookNeverFailsRun(t *testing.T) {
	good, _ := newWebhookServer(t, func(_ int, _ webhookRequest, _ http.ResponseWriter) (int, string) {
		return 200, ""
	})
	bad, badReqs := newWebhookServer(t, func(_ int, _ webhookRequest, _ http.ResponseWriter) (int, string) {
		return 500, "down"
	})
	w, err := NewWebhooks(WebhookConfig{
		DeliveryConfig: DeliveryConfig{URL: good.URL, MaxRetries: -1},
		Events:         map[WebhookEvent]DeliveryConfig{EventRunAfter: {URL: bad.URL, Mode: DeliverySync}},
		AllowInsecure:  true,
	})
	if err != nil {
		t.Fatalf("NewWebhooks: %v", err)
	}
	invoked := false
	agent, llm := webhookAgent(t, &invoked, WithWebhooks(w))
	_, h := runWebhookAgent(t, agent, llm)
	closeWebhooks(t, w)

	if !invoked || h.Arcs[0].Status() != history.ArcStatusDone {
		t.Errorf("invoked=%v arc=%s, want the run to succeed despite the failing after webhook", invoked, h.Arcs[0].Status())
	}
	seen := false
	for _, r := range badReqs() {
		if r.event == "run.after" {
			seen = true
		}
	}
	if !seen {
		t.Error("bad server never saw run.after")
	}
}
