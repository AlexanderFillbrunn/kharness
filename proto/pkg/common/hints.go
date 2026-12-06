package common

import (
	"context"

	"fillbrunn.ai/kube-agent/proto/pkg/events"
)

// This file holds the notification seams: the pieces that let a host plug its
// own real-time plumbing into the harness. Everything here is an interface
// defined in this module; the implementations (Redis, Postgres, in-memory)
// live in the infra modules, and a library user picks whichever fits.
//
// The rule both sides follow: a hint is a wake-up, never the data. The log
// (EventPersistor/EventSource) is the source of truth; a hint only says "read
// again". Because every event carries its session and seq, a reader that
// missed a hint recovers by reading seq > last — on reconnect, or via a plain
// REST read — so hints may be lost without anything being lost.

// EventHint is the wake-up half of a log write: "session X now has events up
// to seq N". It carries no event data on purpose: the reader fetches the
// events themselves from the log by seq, which is also what makes a lost or
// duplicated hint harmless.
type EventHint struct {
	SessionID string `json:"session_id"`
	LastSeq   int    `json:"last_seq"`
}

// EventHintBroker moves event hints from the process that wrote to the log to
// the processes that tail it (an API streaming SSE frames, a UI). It is the
// event counterpart of TokenBroker: tokens stream ephemeral deltas, hints
// announce durable writes.
type EventHintBroker interface {
	// Publish hands one hint to the broker. Publishing must not fail the
	// write that caused it: a hint is best-effort by design.
	Publish(ctx context.Context, hint EventHint) error

	// Subscribe returns a channel of the hints published for one session,
	// closed when the returned cancel func is called or ctx ends.
	Subscribe(ctx context.Context, sessionID string) (<-chan EventHint, func(), error)
}

// HintSink adapts an EventHintBroker to EventSink, so a hint broker slots
// into the existing persistor chain:
//
//	persistor = common.PublishEvents(store, common.HintSink(broker))
//
// Consume groups the batch by session and publishes one hint per session
// carrying the highest seq in it. A publish error is dropped: the reader's
// next read recovers the events by seq.
func HintSink(b EventHintBroker) EventSink {
	if b == nil {
		return nil
	}
	return SinkFromFunc(func(ctx context.Context, evs ...*events.Event) {
		last := map[string]int{}
		for _, ev := range evs {
			if ev.Seq > last[ev.SessionID] {
				last[ev.SessionID] = ev.Seq
			}
		}
		for sessionID, seq := range last {
			_ = b.Publish(ctx, EventHint{SessionID: sessionID, LastSeq: seq})
		}
	})
}

// BrokerTokenSink adapts a TokenBroker to TokenSink, so a worker streams
// through the broker with the existing option:
//
//	worker := agent.NewArcWorker(..., agent.WithTokenSink(common.BrokerTokenSink(broker)))
//
// Publish errors are dropped: a token is ephemeral, and the ASSISTANT_MESSAGE
// event in the log carries the same text.
func BrokerTokenSink(b TokenBroker) TokenSink {
	if b == nil {
		return nil
	}
	return SinkFromFunc(func(ctx context.Context, toks ...StreamToken) {
		for _, tok := range toks {
			_ = b.Publish(ctx, tok)
		}
	})
}

// MemEventHints is an in-memory EventHintBroker: for tests and
// single-process tools, never for a service. It is the shared memBroker
// fan-out.
type MemEventHints struct {
	broker memBroker[EventHint]
}

// NewMemEventHints returns an empty in-memory hint broker.
func NewMemEventHints() *MemEventHints {
	return &MemEventHints{broker: newMemBroker[EventHint]()}
}

// Publish fans one hint out to the session's subscribers.
func (b *MemEventHints) Publish(_ context.Context, hint EventHint) error {
	b.broker.publish(hint.SessionID, hint)
	return nil
}

// Subscribe registers a channel for the session's hints.
func (b *MemEventHints) Subscribe(ctx context.Context, sessionID string) (<-chan EventHint, func(), error) {
	ch, cancel := b.broker.subscribe(ctx, sessionID)
	return ch, cancel, nil
}
