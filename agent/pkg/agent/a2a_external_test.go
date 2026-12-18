package agent

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"fillbrunn.ai/kube-agent/proto/pkg/common"

	"github.com/a2aproject/a2a-go/a2a"
)

// TestA2AExternalMockServer runs the real a2a-go helloworld sample server
// (examples/helloworld/server/jsonrpc) as an external process and drives it
// through A2ASource. Skips unless A2A_MOCK_BIN names the built binary — build it
// with: cp -r $(go env GOMODCACHE)/github.com/a2aproject/a2a-go@v0.3.15/examples/helloworld
// /tmp/a2amock/ && cd /tmp/a2amock && go build -o a2a-mock ./helloworld/server/jsonrpc
func TestA2AExternalMockServer(t *testing.T) {
	bin := os.Getenv("A2A_MOCK_BIN")
	if bin == "" {
		t.Skip("A2A_MOCK_BIN not set; build the a2a-go helloworld sample to run this")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	cmd := exec.Command(bin, "-port", fmt.Sprint(port))
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start mock: %v", err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	base := fmt.Sprintf("http://127.0.0.1:%d", port)

	// Wait for the card.
	deadline := time.Now().Add(10 * time.Second)
	for {
		src, err := A2ASource(context.Background(), testSecrets{}, A2AConfig{Name: "mock", BaseURL: base}, nil)
		if err == nil {
			tasks := src.Tasks.All()
			if len(tasks) != 1 || tasks[0].Name != "mock/hello_world" {
				t.Fatalf("card skills = %v, want [mock/hello_world]", tasks)
			}
			// The card advertises streaming: auto resolves to the stream controller.
			if _, ok := src.Controller.(*streamController); !ok {
				t.Fatalf("auto with streaming card = %T, want *streamController", src.Controller)
			}
			testExternalStream(t, src, base)
			testExternalPoll(t, base)
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("mock never came up: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func testExternalStream(t *testing.T, src TaskSourceResult, base string) {
	t.Helper()
	var mu sync.Mutex
	var events []string
	sink := func(_ context.Context, _ common.TaskRef, ev a2a.Event) {
		mu.Lock()
		defer mu.Unlock()
		switch e := ev.(type) {
		case *a2a.TaskStatusUpdateEvent:
			events = append(events, "status:"+string(e.Status.State)+"|"+messageText(e.Status.Message))
		case *a2a.Message:
			events = append(events, "message:"+messageText(e))
		default:
			events = append(events, fmt.Sprintf("%T", ev))
		}
	}
	src2, err := A2ASource(context.Background(), testSecrets{}, A2AConfig{
		Name: "mock", BaseURL: base, StreamSink: sink,
		Callback: A2ACallback{Mode: A2ACallbackStream},
	}, nil)
	if err != nil {
		t.Fatalf("A2ASource stream: %v", err)
	}
	launch, err := src2.Controller.Start(context.Background(), "mock/hello_world", common.TaskRef{SessionID: "s", ID: "ext-1"}, map[string]any{"args": map[string]any{}})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	if launch.ExternalRef == "" {
		t.Error("launch has no external ref")
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		done := false
		for _, e := range events {
			if strings.HasPrefix(e, "status:completed") || strings.HasPrefix(e, "message:Hello") {
				done = true
			}
		}
		mu.Unlock()
		if done {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	joined := strings.Join(events, ",")
	if !strings.Contains(joined, "Hello, world!") {
		t.Errorf("stream events = %v, want the Hello, world! message", events)
	}
	t.Logf("stream events: %s", joined)
}

func testExternalPoll(t *testing.T, base string) {
	t.Helper()
	var mu sync.Mutex
	var states []string
	sink := func(_ context.Context, _ common.TaskRef, ev a2a.Event) {
		if e, ok := ev.(*a2a.TaskStatusUpdateEvent); ok {
			mu.Lock()
			states = append(states, string(e.Status.State))
			mu.Unlock()
		}
	}
	src, err := A2ASource(context.Background(), testSecrets{}, A2AConfig{
		Name: "mock", BaseURL: base, StreamSink: sink,
		Callback: A2ACallback{Mode: A2ACallbackPoll, Interval: 100 * time.Millisecond},
	}, nil)
	if err != nil {
		t.Fatalf("A2ASource poll: %v", err)
	}
	if _, ok := src.Controller.(*pollController); !ok {
		t.Fatalf("poll mode = %T, want *pollController", src.Controller)
	}
	if _, err := src.Controller.Start(context.Background(), "mock/hello_world", common.TaskRef{SessionID: "s", ID: "ext-2"}, map[string]any{"args": map[string]any{}}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		done := len(states) > 0 && (states[len(states)-1] == "completed" || states[len(states)-1] == "failed")
		mu.Unlock()
		if done {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if s, ok := src.Controller.(common.Stopper); ok {
		_ = s.Stop(context.Background())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(states) == 0 {
		t.Error("poll delivered no terminal state")
	} else {
		t.Logf("poll states: %v", states)
	}
}
