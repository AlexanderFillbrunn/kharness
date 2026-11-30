package redisinfra

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/redis/go-redis/v9"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

// RedisEventHints moves event hints over Redis Pub/Sub, one channel per
// session: "kharness:events:{session}". A hint is only a wake-up ("this
// session now has events up to seq N"); the reader fetches the events from
// the log by seq, so a lost hint costs latency, never data.
//
// Like the token broker it holds ONE psubscribe connection per process
// ("kharness:events:*") and demultiplexes by channel in memory: connections
// scale with broker instances, not sessions.
type RedisEventHints struct {
	d *pubsubDemux[common.EventHint]
}

var _ common.EventHintBroker = (*RedisEventHints)(nil)

// NewRedisEventHints returns the hint broker over the given client.
func NewRedisEventHints(client *redis.Client) *RedisEventHints {
	return &RedisEventHints{d: newDemux(client, eventChannelPrefix+"*",
		func(ch string) string { return strings.TrimPrefix(ch, eventChannelPrefix) },
		func(p string) (common.EventHint, error) {
			var h common.EventHint
			err := json.Unmarshal([]byte(p), &h)
			return h, err
		})}
}

// Publish announces the session's new high-water seq on its channel.
func (b *RedisEventHints) Publish(ctx context.Context, hint common.EventHint) error {
	raw, err := json.Marshal(hint)
	if err != nil {
		return err
	}
	return b.d.publish(ctx, eventChannel(hint.SessionID), string(raw))
}

// Subscribe registers a channel for the session's hints and returns it,
// closed when cancel is called or ctx ends.
func (b *RedisEventHints) Subscribe(ctx context.Context, sessionID string) (<-chan common.EventHint, func(), error) {
	return b.d.subscribe(ctx, sessionID)
}
