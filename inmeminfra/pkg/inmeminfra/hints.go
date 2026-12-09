package inmeminfra

import (
	"context"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

// MemEventHints is an in-memory EventHintBroker: for tests and
// single-process tools, never for a service. It is the shared memBroker
// fan-out.
type MemEventHints struct {
	broker memBroker[common.EventHint]
}

// NewMemEventHints returns an empty in-memory hint broker.
func NewMemEventHints() *MemEventHints {
	return &MemEventHints{broker: newMemBroker[common.EventHint]()}
}

// Publish fans one hint out to the session's subscribers.
func (b *MemEventHints) Publish(_ context.Context, hint common.EventHint) error {
	b.broker.publish(hint.SessionID, hint)
	return nil
}

// Subscribe registers a channel for the session's hints.
func (b *MemEventHints) Subscribe(ctx context.Context, sessionID string) (<-chan common.EventHint, func(), error) {
	ch, cancel := b.broker.subscribe(ctx, sessionID)
	return ch, cancel, nil
}
