package redisinfra

import (
	"context"
	"encoding/json"
	"strings"
	"sync"

	"github.com/redis/go-redis/v9"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

const tokenChannelPrefix = "kharness:tokens:"

func tokenChannel(sessionID string) string { return tokenChannelPrefix + sessionID }

// RedisTokenBroker moves streamed tokens over Redis Pub/Sub, one channel per
// session: "kharness:tokens:{session}".
//
// Scaling: Redis Pub/Sub gives every subscriber its own connection, so a
// broker that opened one per session would scale with sessions. Instead the
// broker holds ONE psubscribe connection per process (pattern
// "kharness:tokens:*") and demultiplexes by channel in memory: connections
// scale with broker processes, not sessions, and one session's channel always
// lands on one node, preserving its order. When a single node's fan-out CPU
// becomes the limit, Redis Cluster shards by channel; past that, swap the
// common.TokenBroker implementation for NATS JetStream — the interface is the
// seam.
type RedisTokenBroker struct {
	client *redis.Client

	mu     sync.Mutex
	subs   map[string]map[chan common.StreamToken]struct{}
	pubsub *redis.PubSub
	done   chan struct{}
}

// NewRedisTokenBroker returns the broker over the given client.
func NewRedisTokenBroker(client *redis.Client) *RedisTokenBroker {
	return &RedisTokenBroker{
		client: client,
		subs:   map[string]map[chan common.StreamToken]struct{}{},
		done:   make(chan struct{}),
	}
}

// Publish sends one token to the session's channel.
func (b *RedisTokenBroker) Publish(ctx context.Context, tok common.StreamToken) error {
	raw, err := json.Marshal(tok)
	if err != nil {
		return err
	}
	return b.client.Publish(ctx, tokenChannel(tok.SessionID), raw).Err()
}

// Subscribe registers a channel for the session's tokens and returns it,
// closed when cancel is called or ctx ends. All subscriptions share the
// broker's one psubscribe connection.
func (b *RedisTokenBroker) Subscribe(ctx context.Context, sessionID string) (<-chan common.StreamToken, func(), error) {
	b.mu.Lock()
	ch := make(chan common.StreamToken, 64)
	if b.subs[sessionID] == nil {
		b.subs[sessionID] = map[chan common.StreamToken]struct{}{}
	}
	b.subs[sessionID][ch] = struct{}{}
	if b.pubsub == nil {
		b.pubsub = b.client.PSubscribe(ctx, tokenChannelPrefix+"*")
		if _, err := b.pubsub.Receive(ctx); err != nil {
			b.mu.Unlock()
			return nil, nil, err
		}
		go b.dispatch()
	}
	b.mu.Unlock()

	var once sync.Once
	cancel := func() {
		once.Do(func() {
			b.mu.Lock()
			defer b.mu.Unlock()
			if set := b.subs[sessionID]; set != nil {
				delete(set, ch)
				close(ch)
				if len(set) == 0 {
					delete(b.subs, sessionID)
				}
			}
		})
	}
	go func() {
		<-ctx.Done()
		cancel()
	}()
	return ch, cancel, nil
}

// dispatch reads the shared psubscribe connection and fans each message out
// to the session's subscribers. It ends when the connection closes; a broker
// that must survive Redis restarts reopens it here (tokens are ephemeral, so
// a gap costs nothing but the deltas in it).
func (b *RedisTokenBroker) dispatch() {
	ch := b.pubsub.Channel()
	for msg := range ch {
		sessionID := strings.TrimPrefix(msg.Channel, tokenChannelPrefix)
		var tok common.StreamToken
		if err := json.Unmarshal([]byte(msg.Payload), &tok); err != nil {
			continue
		}
		b.mu.Lock()
		for sub := range b.subs[sessionID] {
			select {
			case sub <- tok:
			default: // a slow listener drops tokens; they are ephemeral by design
			}
		}
		b.mu.Unlock()
	}
}
