package common

import (
	"context"
	"sync"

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
	return eventSinkFunc(func(ctx context.Context, evs ...*events.Event) {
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

// eventSinkFunc adapts a function to EventSink.
type eventSinkFunc func(ctx context.Context, evs ...*events.Event)

func (f eventSinkFunc) Consume(ctx context.Context, evs ...*events.Event) { f(ctx, evs...) }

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
	return tokenSinkFunc(func(ctx context.Context, tok StreamToken) {
		_ = b.Publish(ctx, tok)
	})
}

type tokenSinkFunc func(ctx context.Context, tok StreamToken)

func (f tokenSinkFunc) Token(ctx context.Context, tok StreamToken) { f(ctx, tok) }

var _ TokenSink = tokenSinkFunc(nil)
var _ EventSink = eventSinkFunc(nil)

// MemEventHints is an in-memory EventHintBroker: for tests and
// single-process tools, never for a service.
type MemEventHints struct {
	mu   sync.Mutex
	subs map[string]map[chan EventHint]struct{}
}

// NewMemEventHints returns an empty in-memory hint broker.
func NewMemEventHints() *MemEventHints {
	return &MemEventHints{subs: map[string]map[chan EventHint]struct{}{}}
}

// Publish fans one hint out to the session's subscribers.
func (b *MemEventHints) Publish(_ context.Context, hint EventHint) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	for ch := range b.subs[hint.SessionID] {
		select {
		case ch <- hint:
		default: // a slow listener misses a hint; it reads the log by seq instead
		}
	}
	return nil
}

// Subscribe registers a channel for the session's hints.
func (b *MemEventHints) Subscribe(ctx context.Context, sessionID string) (<-chan EventHint, func(), error) {
	ch := make(chan EventHint, 64)
	b.mu.Lock()
	if b.subs[sessionID] == nil {
		b.subs[sessionID] = map[chan EventHint]struct{}{}
	}
	b.subs[sessionID][ch] = struct{}{}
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
