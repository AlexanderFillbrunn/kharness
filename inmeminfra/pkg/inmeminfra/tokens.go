package inmeminfra

import (
	"context"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

// MemTokenBroker is an in-memory TokenBroker: for tests and single-process
// tools, never for a service. It is the shared memBroker fan-out.
type MemTokenBroker struct {
	broker memBroker[common.StreamToken]
}

// NewMemTokenBroker returns an empty in-memory broker.
func NewMemTokenBroker() *MemTokenBroker {
	return &MemTokenBroker{broker: newMemBroker[common.StreamToken]()}
}

// Publish fans one token out to the session's subscribers.
func (b *MemTokenBroker) Publish(_ context.Context, tok common.StreamToken) error {
	b.broker.publish(tok.SessionID, tok)
	return nil
}

// Subscribe registers a channel for the session's tokens.
func (b *MemTokenBroker) Subscribe(ctx context.Context, sessionID string) (<-chan common.StreamToken, func(), error) {
	ch, cancel := b.broker.subscribe(ctx, sessionID)
	return ch, cancel, nil
}
