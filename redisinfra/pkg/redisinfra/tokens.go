package redisinfra

import (
	"context"
	"encoding/json"
	"strings"
	"sync"

	"github.com/redis/go-redis/v9"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

const (
	tokenChannelPrefix = "kharness:tokens:"
	eventChannelPrefix = "kharness:events:"
)

func tokenChannel(sessionID string) string { return tokenChannelPrefix + sessionID }
func eventChannel(sessionID string) string { return eventChannelPrefix + sessionID }

// pubsubDemux fans ONE psubscribe connection per process out to per-key
// subscriber channels, so connections scale with broker instances, not with
// the sessions subscribed. One session's channel always lands on one node,
// preserving its order. When a single node's fan-out CPU becomes the limit,
// Redis Cluster shards by channel; past that, swap the implementation behind
// the common.TokenBroker / common.EventHintBroker interfaces — those
// interfaces are the seam.
type pubsubDemux[T any] struct {
	client  *redis.Client
	pattern string
	keyOf   func(channel string) string
	parse   func(payload string) (T, error)

	mu     sync.Mutex
	subs   map[string]map[chan T]struct{}
	pubsub *redis.PubSub
}

func newDemux[T any](client *redis.Client, pattern string, keyOf func(string) string, parse func(string) (T, error)) *pubsubDemux[T] {
	return &pubsubDemux[T]{client: client, pattern: pattern, keyOf: keyOf, parse: parse, subs: map[string]map[chan T]struct{}{}}
}

func (d *pubsubDemux[T]) publish(ctx context.Context, channel, payload string) error {
	return d.client.Publish(ctx, channel, payload).Err()
}

// subscribe registers a channel for one key and returns it, closed when
// cancel is called or ctx ends. All subscriptions share the demux's one
// psubscribe connection.
func (d *pubsubDemux[T]) subscribe(ctx context.Context, key string) (<-chan T, func(), error) {
	d.mu.Lock()
	ch := make(chan T, 64)
	if d.subs[key] == nil {
		d.subs[key] = map[chan T]struct{}{}
	}
	d.subs[key][ch] = struct{}{}
	if d.pubsub == nil {
		d.pubsub = d.client.PSubscribe(ctx, d.pattern)
		if _, err := d.pubsub.Receive(ctx); err != nil {
			d.mu.Unlock()
			return nil, nil, err
		}
		go d.dispatch()
	}
	d.mu.Unlock()

	var once sync.Once
	cancel := func() {
		once.Do(func() {
			d.mu.Lock()
			defer d.mu.Unlock()
			if set := d.subs[key]; set != nil {
				delete(set, ch)
				close(ch)
				if len(set) == 0 {
					delete(d.subs, key)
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
// to the key's subscribers. It ends when the connection closes; a broker that
// must survive Redis restarts reopens it here (hints and tokens are
// ephemeral, so a gap costs nothing but what was in it).
func (d *pubsubDemux[T]) dispatch() {
	ch := d.pubsub.Channel()
	for msg := range ch {
		key := d.keyOf(msg.Channel)
		v, err := d.parse(msg.Payload)
		if err != nil {
			continue
		}
		d.mu.Lock()
		for sub := range d.subs[key] {
			select {
			case sub <- v:
			default: // a slow listener drops the message; it is ephemeral by design
			}
		}
		d.mu.Unlock()
	}
}

// RedisTokenBroker moves streamed tokens over Redis Pub/Sub, one channel per
// session: "kharness:tokens:{session}". It holds ONE psubscribe connection per
// process ("kharness:tokens:*") and demultiplexes by channel in memory.
type RedisTokenBroker struct {
	d *pubsubDemux[common.StreamToken]
}

var _ common.TokenBroker = (*RedisTokenBroker)(nil)

// NewRedisTokenBroker returns the broker over the given client.
func NewRedisTokenBroker(client *redis.Client) *RedisTokenBroker {
	return &RedisTokenBroker{d: newDemux(client, tokenChannelPrefix+"*",
		func(ch string) string { return strings.TrimPrefix(ch, tokenChannelPrefix) },
		func(p string) (common.StreamToken, error) {
			var tok common.StreamToken
			err := json.Unmarshal([]byte(p), &tok)
			return tok, err
		})}
}

// Publish sends one token to the session's channel.
func (b *RedisTokenBroker) Publish(ctx context.Context, tok common.StreamToken) error {
	raw, err := json.Marshal(tok)
	if err != nil {
		return err
	}
	return b.d.publish(ctx, tokenChannel(tok.SessionID), string(raw))
}

// Subscribe registers a channel for the session's tokens and returns it,
// closed when cancel is called or ctx ends.
func (b *RedisTokenBroker) Subscribe(ctx context.Context, sessionID string) (<-chan common.StreamToken, func(), error) {
	return b.d.subscribe(ctx, sessionID)
}
