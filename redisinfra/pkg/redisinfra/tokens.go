package redisinfra

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/redis/go-redis/v9"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

// RedisTokenBroker moves streamed tokens over Redis Pub/Sub, channel
// "kharness:tokens:{session}", so a worker in one process reaches listeners in
// another.
type RedisTokenBroker struct {
	client *redis.Client
}

// NewRedisTokenBroker returns the broker over the given client.
func NewRedisTokenBroker(client *redis.Client) *RedisTokenBroker {
	return &RedisTokenBroker{client: client}
}

// Publish sends one token to the session's channel.
func (b *RedisTokenBroker) Publish(ctx context.Context, tok common.StreamToken) error {
	raw, err := json.Marshal(tok)
	if err != nil {
		return err
	}
	return b.client.Publish(ctx, tokenChannel(tok.SessionID), raw).Err()
}

// Subscribe returns a channel of the session's tokens until cancel is called
// or ctx ends.
func (b *RedisTokenBroker) Subscribe(ctx context.Context, sessionID string) (<-chan common.StreamToken, func(), error) {
	pubsub := b.client.Subscribe(ctx, tokenChannel(sessionID))
	if _, err := pubsub.Receive(ctx); err != nil {
		_ = pubsub.Close()
		return nil, nil, err
	}
	out := make(chan common.StreamToken, 64)
	done := make(chan struct{})
	go func() {
		defer close(out)
		ch := pubsub.Channel()
		for {
			select {
			case <-ctx.Done():
				return
			case <-done:
				return
			case msg, ok := <-ch:
				if !ok {
					return
				}
				var tok common.StreamToken
				if err := json.Unmarshal([]byte(msg.Payload), &tok); err != nil {
					continue
				}
				select {
				case out <- tok:
				default: // slow listener drops tokens; they are ephemeral
				}
			}
		}
	}()
	return out, func() {
		close(done)
		_ = pubsub.Close()
	}, nil
}

func tokenChannel(sessionID string) string {
	return fmt.Sprintf("kharness:tokens:%s", sessionID)
}
