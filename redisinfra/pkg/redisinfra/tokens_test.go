package redisinfra

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

func TestTokenBrokerRoutesBySession(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	broker := NewRedisTokenBroker(client)
	ctx := context.Background()

	chA, cancelA, err := broker.Subscribe(ctx, "s-a")
	if err != nil {
		t.Fatalf("subscribe A: %v", err)
	}
	defer cancelA()
	chB, cancelB, err := broker.Subscribe(ctx, "s-b")
	if err != nil {
		t.Fatalf("subscribe B: %v", err)
	}
	defer cancelB()

	// Both subscriptions share the broker's one psubscribe connection: the
	// pool does not grow with subscriptions (publish may take one more).
	if got := client.PoolStats().TotalConns; got > 2 {
		t.Fatalf("pool holds %d connections after two subscriptions, want <= 2", got)
	}

	if err := broker.Publish(ctx, common.StreamToken{SessionID: "s-a", ArcID: "a1", MessageID: "m1", Content: "hi", Seq: 1}); err != nil {
		t.Fatal(err)
	}
	if err := broker.Publish(ctx, common.StreamToken{SessionID: "s-b", ArcID: "a2", MessageID: "m2", Content: "yo", Seq: 1}); err != nil {
		t.Fatal(err)
	}

	select {
	case tok := <-chA:
		if tok.SessionID != "s-a" || tok.Content != "hi" {
			t.Fatalf("A got %+v", tok)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("A got nothing")
	}
	select {
	case tok := <-chB:
		if tok.SessionID != "s-b" || tok.Content != "yo" {
			t.Fatalf("B got %+v", tok)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("B got nothing")
	}
	// A must not have received B's token.
	select {
	case tok := <-chA:
		t.Fatalf("A got a cross-session token %+v", tok)
	default:
	}
}


