package agent

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/a2a"
	"github.com/a2aproject/a2a-go/a2aclient"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

func testA2AClient(t *testing.T, baseURL string) *a2aclient.Client {
	t.Helper()
	card := &a2a.AgentCard{
		Name: "remote", URL: baseURL, PreferredTransport: a2a.TransportProtocolJSONRPC,
		Capabilities: a2a.AgentCapabilities{Streaming: true, PushNotifications: true},
	}
	client, err := a2aclient.NewFromCard(context.Background(), card, a2aclient.WithJSONRPCTransport(nil))
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	return client
}

func TestNewA2AControllerModes(t *testing.T) {
	fx := newA2AFixture(t)
	client := testA2AClient(t, fx.server.URL)
	logger := slog.Default()
	cfg := A2AConfig{Name: "remote"}

	c, err := NewA2AController(client, cfg, time.Second, logger)
	if err != nil {
		t.Fatalf("default mode: %v", err)
	}
	if _, ok := c.(*webhookController); !ok {
		t.Errorf("default mode controller = %T, want *webhookController", c)
	}

	cfg.Callback = A2ACallback{Mode: A2ACallbackAPI}
	if _, err := NewA2AController(client, cfg, time.Second, logger); err == nil {
		t.Error("api mode without api_url was accepted")
	}
	cfg.Callback.APIURL = "https://api.example.com"
	c, err = NewA2AController(client, cfg, time.Second, logger)
	if err != nil {
		t.Fatalf("api mode: %v", err)
	}
	wc, ok := c.(*webhookController)
	if !ok || wc.pushURL != "https://api.example.com/a2a/notify" {
		t.Errorf("api mode push URL = %v (%T)", wc, c)
	}

	cfg.Callback = A2ACallback{Mode: A2ACallbackStream, APIURL: ""}
	c, err = NewA2AController(client, cfg, time.Second, logger)
	if err != nil {
		t.Fatalf("stream mode: %v", err)
	}
	if _, ok := c.(*streamController); !ok {
		t.Errorf("stream mode controller = %T, want *streamController", c)
	}

	cfg.Callback = A2ACallback{Mode: "carrier-pigeon"}
	if _, err := NewA2AController(client, cfg, time.Second, logger); err == nil {
		t.Error("unknown mode was accepted")
	}
}

func TestWebhookControllerRegistersPushURLPerTask(t *testing.T) {
	fx := newA2AFixture(t)
	cfg := A2AConfig{Name: "remote", BaseURL: fx.server.URL, WebhookURL: "http://127.0.0.1:9/a2a/notify"}
	src, err := A2ASource(context.Background(), testSecrets{}, cfg, nil)
	if err != nil {
		t.Fatalf("A2ASource: %v", err)
	}
	launch, err := src.Controller.Start(context.Background(), "remote/research", common.TaskRef{SessionID: "s", ID: "task-1"}, map[string]any{"args": map[string]any{"topic": "x"}})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if launch.ExternalRef != "srv-task-1" {
		t.Errorf("external ref = %q, want srv-task-1", launch.ExternalRef)
	}
	fx.mu.Lock()
	defer fx.mu.Unlock()
	if fx.pushURL != "http://127.0.0.1:9/a2a/notify" {
		t.Errorf("registered push URL = %q, want the webhook URL", fx.pushURL)
	}
}

func TestStreamControllerDeliversEventsToTheSink(t *testing.T) {
	fx := newA2AFixture(t)
	fx.streaming = true
	client := testA2AClient(t, fx.server.URL)

	var mu sync.Mutex
	var got []string
	sink := func(_ context.Context, _ common.TaskRef, ev a2a.Event) {
		if e, ok := ev.(*a2a.TaskStatusUpdateEvent); ok {
			mu.Lock()
			got = append(got, string(e.Status.State))
			mu.Unlock()
		}
	}
	c := &streamController{a2aController: &a2aController{client: client, timeout: 2 * time.Second, logger: slog.Default()}, sink: sink}
	launch, err := c.Start(context.Background(), "remote/research", common.TaskRef{SessionID: "s", ID: "task-9"}, map[string]any{"args": map[string]any{}})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if launch.ExternalRef != "task-9" {
		t.Errorf("stream launch external ref = %q, want the caller's ref", launch.ExternalRef)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(got)
		mu.Unlock()
		if n >= 2 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 2 || got[0] != "working" || got[1] != "completed" {
		t.Errorf("sink saw %v, want [working completed] in order", got)
	}
}
