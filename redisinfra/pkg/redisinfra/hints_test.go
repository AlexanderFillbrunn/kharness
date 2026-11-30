package redisinfra

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

func TestEventHintsRouteBySession(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	hints := NewRedisEventHints(client)
	ctx := context.Background()

	chA, cancelA, err := hints.Subscribe(ctx, "s-a")
	if err != nil {
		t.Fatalf("subscribe A: %v", err)
	}
	defer cancelA()
	chB, cancelB, err := hints.Subscribe(ctx, "s-b")
	if err != nil {
		t.Fatalf("subscribe B: %v", err)
	}
	defer cancelB()

	// Both subscriptions share the broker's one psubscribe connection: the
	// pool does not grow with subscriptions (publish may take one more).
	if got := client.PoolStats().TotalConns; got > 2 {
		t.Fatalf("pool holds %d connections after two subscriptions, want <= 2", got)
	}

	if err := hints.Publish(ctx, common.EventHint{SessionID: "s-a", LastSeq: 41}); err != nil {
		t.Fatal(err)
	}
	if err := hints.Publish(ctx, common.EventHint{SessionID: "s-b", LastSeq: 7}); err != nil {
		t.Fatal(err)
	}

	select {
	case h := <-chA:
		if h.SessionID != "s-a" || h.LastSeq != 41 {
			t.Fatalf("A got %+v", h)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("A got no hint")
	}
	select {
	case h := <-chB:
		if h.SessionID != "s-b" || h.LastSeq != 7 {
			t.Fatalf("B got %+v", h)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("B got no hint")
	}
	// A must not have received B's hint.
	select {
	case h := <-chA:
		t.Fatalf("A got a cross-session hint %+v", h)
	default:
	}
}

// Hints and tokens ride separate channels, so a token broker and a hint
// broker on the same client do not see each other's messages.
func TestHintsAndTokensDoNotCrossChannels(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	hints := NewRedisEventHints(client)
	tokens := NewRedisTokenBroker(client)
	ctx := context.Background()

	hCh, cancelH, err := hints.Subscribe(ctx, "s1")
	if err != nil {
		t.Fatal(err)
	}
	defer cancelH()
	tCh, cancelT, err := tokens.Subscribe(ctx, "s1")
	if err != nil {
		t.Fatal(err)
	}
	defer cancelT()

	if err := tokens.Publish(ctx, common.StreamToken{SessionID: "s1", MessageID: "m1", Content: "hi", Seq: 1}); err != nil {
		t.Fatal(err)
	}
	if err := hints.Publish(ctx, common.EventHint{SessionID: "s1", LastSeq: 9}); err != nil {
		t.Fatal(err)
	}

	select {
	case tok := <-tCh:
		if tok.Content != "hi" {
			t.Fatalf("token channel got %+v", tok)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no token")
	}
	select {
	case h := <-hCh:
		if h.LastSeq != 9 {
			t.Fatalf("hint channel got %+v", h)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no hint")
	}
	select {
	case h := <-hCh:
		t.Fatalf("hint channel got a token %+v", h)
	default:
	}
	select {
	case tok := <-tCh:
		t.Fatalf("token channel got a hint %+v", tok)
	default:
	}
}
