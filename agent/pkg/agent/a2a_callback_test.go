package agent

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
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

	// No mode and no card capabilities: auto resolves to poll.
	c, err := NewA2AController(client, cfg, nil, time.Second, logger)
	if err != nil {
		t.Fatalf("default mode: %v", err)
	}
	if _, ok := c.(*pollController); !ok {
		t.Errorf("auto with a bare card = %T, want *pollController", c)
	}
	// A card advertising push notifications resolves to the push controller.
	pushCard := &a2a.AgentCard{Capabilities: a2a.AgentCapabilities{PushNotifications: true}}
	c, err = NewA2AController(client, cfg, pushCard, time.Second, logger)
	if err != nil {
		t.Fatalf("auto with push card: %v", err)
	}
	if _, ok := c.(*pushController); !ok {
		t.Errorf("auto with push card = %T, want *pushController", c)
	}

	cfg.Callback = A2ACallback{Mode: A2ACallbackAPI}
	if _, err := NewA2AController(client, cfg, nil, time.Second, logger); err == nil {
		t.Error("api mode without api_url was accepted")
	}
	cfg.Callback.APIURL = "https://api.example.com"
	c, err = NewA2AController(client, cfg, nil, time.Second, logger)
	if err != nil {
		t.Fatalf("api mode: %v", err)
	}
	wc, ok := c.(*pushController)
	if !ok || wc.pushURL != "https://api.example.com/a2a/notify" {
		t.Errorf("api mode push URL = %v (%T)", wc, c)
	}

	cfg.Callback = A2ACallback{Mode: A2ACallbackStream, APIURL: ""}
	c, err = NewA2AController(client, cfg, nil, time.Second, logger)
	if err != nil {
		t.Fatalf("stream mode: %v", err)
	}
	if _, ok := c.(*streamController); !ok {
		t.Errorf("stream mode controller = %T, want *streamController", c)
	}

	cfg.Callback = A2ACallback{Mode: "carrier-pigeon"}
	if _, err := NewA2AController(client, cfg, nil, time.Second, logger); err == nil {
		t.Error("unknown mode was accepted")
	}
}

func TestWebhookControllerRegistersPushURLPerTask(t *testing.T) {
	fx := newA2AFixture(t)
	cfg := A2AConfig{Name: "remote", BaseURL: fx.server.URL, Callback: A2ACallback{Mode: A2ACallbackAPI, APIURL: "http://127.0.0.1:9"}}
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

func TestCallbackModeAutoResolvesFromCardCapabilities(t *testing.T) {
	stream := &a2a.AgentCard{Capabilities: a2a.AgentCapabilities{Streaming: true}}
	push := &a2a.AgentCard{Capabilities: a2a.AgentCapabilities{PushNotifications: true}}
	bare := &a2a.AgentCard{}
	cb := A2ACallback{}
	if got := cb.resolve(stream); got != A2ACallbackStream {
		t.Errorf("streaming card → %q, want stream", got)
	}
	if got := cb.resolve(push); got != A2ACallbackInProcess {
		t.Errorf("push card → %q, want in_process", got)
	}
	if got := (A2ACallback{APIURL: "https://api.example.com"}).resolve(push); got != A2ACallbackAPI {
		t.Errorf("push card + api_url → %q, want api", got)
	}
	if got := cb.resolve(bare); got != A2ACallbackPoll {
		t.Errorf("bare card → %q, want poll", got)
	}
	if got := (A2ACallback{Mode: A2ACallbackStream}).resolve(bare); got != A2ACallbackStream {
		t.Errorf("explicit stream overrides bare card → %q, want stream", got)
	}
}

func TestPollControllerPollsUntilTerminal(t *testing.T) {
	fx := newA2AFixture(t)
	client := testA2AClient(t, fx.server.URL)

	var mu sync.Mutex
	var states []string
	sink := func(_ context.Context, _ common.TaskRef, ev a2a.Event) {
		if e, ok := ev.(*a2a.TaskStatusUpdateEvent); ok {
			mu.Lock()
			states = append(states, string(e.Status.State))
			mu.Unlock()
		}
	}
	c := &pollController{a2aController: &a2aController{client: client, timeout: 2 * time.Second, logger: slog.Default()}, sink: sink, interval: time.Millisecond}
	if _, err := c.Start(context.Background(), "remote/research", common.TaskRef{SessionID: "s", ID: "task-7"}, map[string]any{"args": map[string]any{}}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(states)
		mu.Unlock()
		if n > 0 {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(states) == 0 || states[len(states)-1] != "completed" {
		t.Errorf("sink saw %v, want a terminal completed", states)
	}
	if err := c.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestPushControllerStartsListenerLazilyAndStopsIt(t *testing.T) {
	fx := newA2AFixture(t)
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusAccepted) })
	cfg := A2AConfig{Name: "remote", BaseURL: fx.server.URL, WebhookHandler: handler, Callback: A2ACallback{Mode: A2ACallbackInProcess}}
	src, err := A2ASource(context.Background(), testSecrets{}, cfg, nil)
	if err != nil {
		t.Fatalf("A2ASource: %v", err)
	}
	pc, ok := src.Controller.(*pushController)
	if !ok {
		t.Fatalf("controller = %T, want *pushController", src.Controller)
	}
	if pc.pushURL != "" {
		t.Fatal("listener started before any task")
	}
	if _, err := src.Controller.Start(context.Background(), "remote/research", common.TaskRef{SessionID: "s", ID: "task-1"}, map[string]any{"args": map[string]any{}}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if pc.pushURL == "" || !strings.HasPrefix(pc.pushURL, "http://127.0.0.1:") {
		t.Fatalf("after Start, push URL = %q, want a loopback URL", pc.pushURL)
	}
	fx.mu.Lock()
	registered := fx.pushURL
	fx.mu.Unlock()
	if registered != pc.pushURL {
		t.Errorf("registered push URL = %q, want the listener's %q", registered, pc.pushURL)
	}
	// The listener actually serves the webhook.
	resp, err := http.Post(pc.pushURL, "application/json", strings.NewReader(`{"id":"srv-task-1","status":{"state":"working"}}`))
	if err != nil || resp.StatusCode != http.StatusAccepted {
		t.Errorf("webhook POST = %v %v, want 202", resp, err)
	}
	if resp != nil {
		resp.Body.Close()
	}
	stopper, ok := src.Controller.(common.Stopper)
	if !ok {
		t.Fatal("pushController does not implement common.Stopper")
	}
	if err := stopper.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := stopper.Stop(context.Background()); err != nil {
		t.Fatalf("second Stop: %v", err)
	}
	if _, err := http.Post(pc.pushURL, "application/json", strings.NewReader(`{}`)); err == nil {
		t.Error("listener still serving after Stop")
	}
}

func TestAutoModeHonorsOverridesAtTheFactory(t *testing.T) {
	fx := newA2AFixture(t)
	client := testA2AClient(t, fx.server.URL)
	logger := slog.Default()
	pushCard := &a2a.AgentCard{Capabilities: a2a.AgentCapabilities{PushNotifications: true}}

	// auto + push card + api_url: api mode, push URL derived from api_url.
	cfg := A2AConfig{Name: "remote", Callback: A2ACallback{Mode: A2ACallbackAuto, APIURL: "https://api.example.com"}}
	c, err := NewA2AController(client, cfg, pushCard, time.Second, logger)
	if err != nil {
		t.Fatalf("auto+api_url: %v", err)
	}
	pc, ok := c.(*pushController)
	if !ok || pc.pushURL != "https://api.example.com/a2a/notify" {
		t.Errorf("auto+api_url = %T %+v, want pushController with the api URL", c, pc)
	}

	// auto + bare card + interval: poll mode with the configured interval.
	cfg = A2AConfig{Name: "remote", Callback: A2ACallback{Mode: A2ACallbackAuto, Interval: 7 * time.Second}}
	c, err = NewA2AController(client, cfg, &a2a.AgentCard{}, time.Second, logger)
	if err != nil {
		t.Fatalf("auto+poll: %v", err)
	}
	poll, ok := c.(*pollController)
	if !ok || poll.interval != 7*time.Second {
		t.Errorf("auto+bare card = %T, want pollController with the configured interval", c)
	}
}

func TestPollControllerReportsOnlyTerminalAskOrNewMessage(t *testing.T) {
	fx := newA2AFixture(t)
	// submitted at launch; working (first change), working (steady, no report), working with a new message
	// (notification), input-required (ask), input-required (no repeat),
	// completed (terminal).
	fx.getStates = []string{"working", "working", "working", "input-required", "input-required", "completed"}
	fx.getMsgs = []string{"", "", "halfway there", "", "", ""}
	client := testA2AClient(t, fx.server.URL)

	var mu sync.Mutex
	var got []string
	sink := func(_ context.Context, _ common.TaskRef, ev a2a.Event) {
		if e, ok := ev.(*a2a.TaskStatusUpdateEvent); ok {
			mu.Lock()
			got = append(got, string(e.Status.State)+"|"+messageText(e.Status.Message))
			mu.Unlock()
		}
	}
	c := &pollController{a2aController: &a2aController{client: client, timeout: 2 * time.Second, logger: slog.Default()}, sink: sink, interval: time.Millisecond}
	if _, err := c.Start(context.Background(), "remote/research", common.TaskRef{SessionID: "s", ID: "task-9"}, map[string]any{"args": map[string]any{}}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(got)
		mu.Unlock()
		if n >= 3 && got[n-1] == "completed|" {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	_ = c.Stop(context.Background())
	mu.Lock()
	defer mu.Unlock()
	want := []string{"working|", "working|halfway there", "input-required|", "completed|"}
	if fmt.Sprintf("%v", got) != fmt.Sprintf("%v", want) {
		t.Errorf("sink saw %v, want %v (steady ticks suppressed)", got, want)
	}
}

// Auto mode end to end through A2ASource: a card without capabilities yields
// the poll controller, a task starts, and the terminal poll reaches the sink.
func TestA2AAutoModePollsThroughTheSource(t *testing.T) {
	fx := newA2AFixture(t)
	fx.getStates = []string{"working", "completed"}
	var mu sync.Mutex
	var got []string
	sink := func(_ context.Context, _ common.TaskRef, ev a2a.Event) {
		if e, ok := ev.(*a2a.TaskStatusUpdateEvent); ok {
			mu.Lock()
			got = append(got, string(e.Status.State))
			mu.Unlock()
		}
	}
	src, err := A2ASource(context.Background(), testSecrets{}, A2AConfig{
		Name: "remote", BaseURL: fx.server.URL, StreamSink: sink,
		Callback: A2ACallback{Mode: A2ACallbackAuto, Interval: time.Millisecond},
	}, nil)
	if err != nil {
		t.Fatalf("A2ASource: %v", err)
	}
	if _, ok := src.Controller.(*pollController); !ok {
		t.Fatalf("auto with a bare card = %T, want *pollController", src.Controller)
	}
	if _, err := src.Controller.Start(context.Background(), "remote/research", common.TaskRef{SessionID: "s", ID: "task-11"}, map[string]any{"args": map[string]any{}}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		done := len(got) > 0 && got[len(got)-1] == "completed"
		mu.Unlock()
		if done {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	if s, ok := src.Controller.(common.Stopper); ok {
		_ = s.Stop(context.Background())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) == 0 || got[len(got)-1] != "completed" {
		t.Errorf("sink saw %v, want a terminal completed", got)
	}
}

func TestNotifyPathIsConfigurable(t *testing.T) {
	fx := newA2AFixture(t)
	client := testA2AClient(t, fx.server.URL)
	logger := slog.Default()

	// api mode: the full callback URL is api_url + notify_path.
	cfg := A2AConfig{Name: "remote", Callback: A2ACallback{Mode: A2ACallbackAPI, APIURL: "https://api.example.com/", NotifyPath: "/hook"}}
	c, err := NewA2AController(client, cfg, nil, time.Second, logger)
	if err != nil {
		t.Fatalf("api mode: %v", err)
	}
	if pc := c.(*pushController); pc.pushURL != "https://api.example.com/hook" {
		t.Errorf("push URL = %q, want https://api.example.com/hook", pc.pushURL)
	}

	// in_process mode: the lazy listener serves the configured path.
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusAccepted) })
	cfg = A2AConfig{Name: "remote", BaseURL: fx.server.URL, WebhookHandler: handler,
		Callback: A2ACallback{Mode: A2ACallbackInProcess, NotifyPath: "/hook"}}
	src, err := A2ASource(context.Background(), testSecrets{}, cfg, nil)
	if err != nil {
		t.Fatalf("A2ASource: %v", err)
	}
	pc := src.Controller.(*pushController)
	if _, err := src.Controller.Start(context.Background(), "remote/research", common.TaskRef{SessionID: "s", ID: "task-1"}, map[string]any{"args": map[string]any{}}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if !strings.HasSuffix(pc.pushURL, "/hook") {
		t.Errorf("listener URL = %q, want it to end in /hook", pc.pushURL)
	}
	resp, err := http.Post(pc.pushURL, "application/json", strings.NewReader(`{}`))
	if err != nil || resp.StatusCode != http.StatusAccepted {
		t.Errorf("POST %s = %v %v, want 202", pc.pushURL, resp, err)
	}
	if resp != nil {
		resp.Body.Close()
	}
	if s, ok := src.Controller.(common.Stopper); ok {
		_ = s.Stop(context.Background())
	}
}
