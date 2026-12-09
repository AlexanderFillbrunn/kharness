package inmeminfra

import (
	"context"
	"errors"
	"sync"
	"time"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

// This file holds the single-process ("local") implementations of the
// coordination seams: cancels, leases and the work queue. They are the
// in-memory plumbing for tests and single-process tools (a CLI), never a
// service. Each one satisfies the worker-facing interfaces of the agent
// module (CancelNotifier/CancelWatcher, ArcLease/SessionLease,
// CompactionStarter) structurally, so agent never imports this file's
// consumers and nothing here imports agent.

// MemCancels is a cancel notifier and watcher for one process: NotifyCancel
// closes every channel watching the arc, and a channel nobody will close is
// what a watcher that cannot subscribe returns, since the run has to go on
// either way. The cancel itself is in the log; this is only the fast path
// that reaches a run mid-tool or mid-stream.
type MemCancels struct {
	mu       sync.Mutex
	watchers map[common.ArcRef]map[chan struct{}]bool
}

// NewMemCancels returns an empty in-process cancel hub.
func NewMemCancels() *MemCancels {
	return &MemCancels{watchers: map[common.ArcRef]map[chan struct{}]bool{}}
}

// Watch registers a channel closed when the arc is cancelled.
func (c *MemCancels) Watch(_ context.Context, ref common.ArcRef) (<-chan struct{}, func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.watchers == nil {
		c.watchers = map[common.ArcRef]map[chan struct{}]bool{}
	}
	if c.watchers[ref] == nil {
		c.watchers[ref] = map[chan struct{}]bool{}
	}
	cancelled := make(chan struct{})
	c.watchers[ref][cancelled] = true

	return cancelled, func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		// A channel the notifier has already closed is gone from the map, so
		// stopping after a cancel does nothing and never closes twice.
		if watching, ok := c.watchers[ref]; ok {
			delete(watching, cancelled)
			if len(watching) == 0 {
				delete(c.watchers, ref)
			}
		}
	}
}

// NotifyCancel closes every channel watching the arc. Watching again after
// this gets a channel nobody closes, which is correct: the cancel is in the
// log, and a run that starts after it reads it there.
func (c *MemCancels) NotifyCancel(_ context.Context, ref common.ArcRef) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for cancelled := range c.watchers[ref] {
		close(cancelled)
	}
	delete(c.watchers, ref)
	return nil
}

// MemArcLease is an ArcLease-shaped lock for one process: it keeps two runs
// off one arc. It never expires and never fences a writer — in one process
// the holder is a live goroutine, so a held arc is a busy arc.
type MemArcLease struct {
	mu   sync.Mutex
	held map[common.ArcRef]bool
}

// NewMemArcLease returns an empty in-process arc lease.
func NewMemArcLease() *MemArcLease { return &MemArcLease{held: map[common.ArcRef]bool{}} }

// Acquire never returns an error: what it consults is in this process. ok is
// false when somebody else holds the arc, which is not a failure.
func (l *MemArcLease) Acquire(_ context.Context, ref common.ArcRef) (func(), bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.held == nil {
		l.held = map[common.ArcRef]bool{}
	}
	if l.held[ref] {
		return nil, false, nil
	}
	l.held[ref] = true
	return func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		delete(l.held, ref)
	}, true, nil
}

// MemSessionLease is a session-scoped lease for one process, the shape a
// compaction worker takes: the first handler to take any compaction item for
// the session excludes every other from computing one for it.
type MemSessionLease struct {
	mu   sync.Mutex
	held map[string]bool
}

// NewMemSessionLease returns an empty in-process session lease.
func NewMemSessionLease() *MemSessionLease { return &MemSessionLease{held: map[string]bool{}} }

// Acquire never returns an error: what it consults is in this process.
func (l *MemSessionLease) Acquire(_ context.Context, sessionID string) (func(), bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.held == nil {
		l.held = map[string]bool{}
	}
	if l.held[sessionID] {
		return nil, false, nil
	}
	l.held[sessionID] = true
	return func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		delete(l.held, sessionID)
	}, true, nil
}

// NoopLease is an ArcLease-shaped lease that always grants and never excludes
// anything. It is for a caller that serializes Work itself — a one-shot CLI
// that processes one prompt per process invocation and never has two runs on
// one arc — where a real lease could never be contended and would only be a
// map to maintain. It is NOT a default: a caller that serves items
// concurrently (a queue's Consume) must take a lease that actually excludes,
// or two runs fold the same log and write at once.
type NoopLease struct{}

// Acquire always grants.
func (NoopLease) Acquire(context.Context, common.ArcRef) (func(), bool, error) {
	return func() {}, true, nil
}

// NoopSessionLease is the SessionLease-shaped counterpart of NoopLease.
type NoopSessionLease struct{}

// Acquire always grants.
func (NoopSessionLease) Acquire(context.Context, string) (func(), bool, error) {
	return func() {}, true, nil
}

// retryDelay is how long a MemWorkQueue consumer waits before re-running an
// item whose arc or session lease was held.
const retryDelay = 50 * time.Millisecond

// MemWorkQueue is a WorkQueue for one process: a buffered channel of work
// items that Consume serves on per-item goroutines, so arcs run in parallel
// and the per-arc lease serializes the runs of one arc. Delivery is
// at-least-once by construction: an item whose lease is held is retried, not
// dropped, and a duplicate would cost a replay and nothing else.
//
// It satisfies WorkEnqueuer, CompactionEnqueuer and the agent's
// CompactionStarter (StartCompaction), so one queue wires both workers of a
// single-process deployment.
type MemWorkQueue struct {
	ch chan common.WorkItem

	// OnSettled, when set, is called once per item when it is finally worked
	// or has failed — never for a lease-held retry. A failed item is dropped
	// after the call, like a UI reporting the end of a run.
	OnSettled func(item common.WorkItem, err error)

	// retry waits between lease-held retries; the field exists for tests.
	retry time.Duration
}

// NewMemWorkQueue returns an empty in-process work queue.
func NewMemWorkQueue() *MemWorkQueue {
	return &MemWorkQueue{ch: make(chan common.WorkItem, 256), retry: retryDelay}
}

// Enqueue adds an arc item. It blocks when the queue is full until there is
// room or ctx ends, because an enqueue must not fail silently.
func (q *MemWorkQueue) Enqueue(ctx context.Context, ref common.ArcRef, agentID string, triggerSeq int) error {
	item := common.WorkItem{SessionID: ref.SessionID, ArcID: ref.ArcID, AgentID: agentID, TriggerSeq: triggerSeq}
	select {
	case q.ch <- item:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// EnqueueCompaction adds a compaction item.
func (q *MemWorkQueue) EnqueueCompaction(ctx context.Context, sessionID, requestID, agentID string) error {
	item := common.WorkItem{SessionID: sessionID, AgentID: agentID, Kind: common.WorkItemKindCompaction, RequestID: requestID}
	select {
	case q.ch <- item:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// StartCompaction enqueues the compaction, satisfying the agent's
// CompactionStarter: it returns as soon as the item is queued, never after
// the compaction ran.
func (q *MemWorkQueue) StartCompaction(ctx context.Context, sessionID, requestID, agentID string) {
	_ = q.EnqueueCompaction(ctx, sessionID, requestID, agentID)
}

// Consume serves items until ctx is cancelled, then waits for the in-flight
// items to finish before returning, so a shutdown drains the queue.
func (q *MemWorkQueue) Consume(ctx context.Context, arcs common.ArcRunner, compactions common.CompactionRunner) error {
	var wg sync.WaitGroup
	defer wg.Wait()
	for {
		select {
		case <-ctx.Done():
			return nil
		case item := <-q.ch:
			wg.Add(1)
			go func() {
				defer wg.Done()
				q.serve(ctx, item, arcs, compactions)
			}()
		}
	}
}

// serve works one item: arc items go to arcs, compaction items to
// compactions. An item whose lease is held is retried after a pause, since
// the holder's run covers it by then.
func (q *MemWorkQueue) serve(ctx context.Context, item common.WorkItem, arcs common.ArcRunner, compactions common.CompactionRunner) {
	for {
		var worked bool
		var err error
		if item.Kind == common.WorkItemKindCompaction {
			if compactions == nil {
				q.settle(item, nil) // no compaction consumer: dropped, documented
				return
			}
			worked, err = compactions.Work(ctx, item.SessionID, item.RequestID, item.AgentID)
		} else {
			worked, err = arcs.Work(ctx, common.ArcRef{SessionID: item.SessionID, ArcID: item.ArcID}, item.AgentID, item.TriggerSeq)
		}
		if err != nil {
			q.settle(item, err)
			return
		}
		if worked {
			q.settle(item, nil)
			return
		}
		delay := q.retry
		if delay <= 0 {
			delay = retryDelay
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

func (q *MemWorkQueue) settle(item common.WorkItem, err error) {
	if q.OnSettled != nil {
		q.OnSettled(item, err)
	}
}

// Len reports how many items are waiting, for tests.
func (q *MemWorkQueue) Len() int { return len(q.ch) }

// memBroker is the shared in-memory fan-out behind MemTokenBroker and
// MemEventHints: one subscriber map per session, non-blocking sends so a slow
// listener drops messages, and a once-only cancel that also fires when the
// subscriber's context ends.
type memBroker[T any] struct {
	mu   sync.Mutex
	subs map[string]map[chan T]struct{}
}

func newMemBroker[T any]() memBroker[T] {
	return memBroker[T]{subs: map[string]map[chan T]struct{}{}}
}

// publish fans one message out to the session's subscribers. A slow listener
// drops it; messages are ephemeral by design.
func (b *memBroker[T]) publish(sessionID string, msg T) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for ch := range b.subs[sessionID] {
		select {
		case ch <- msg:
		default:
		}
	}
}

// subscribe registers a channel for the session's messages and returns it
// with a cancel func that removes and closes it exactly once.
func (b *memBroker[T]) subscribe(ctx context.Context, sessionID string) (<-chan T, func()) {
	ch := make(chan T, 64)
	b.mu.Lock()
	if b.subs[sessionID] == nil {
		b.subs[sessionID] = map[chan T]struct{}{}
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
	return ch, cancel
}

// DirectWorkQueue is a WorkQueue for a single worker in the caller's own
// goroutine: Enqueue works the item inline, before it returns, so no consumer
// goroutine ever exists and Consume only registers the runners and then waits
// for the context to end. It is the queue a one-shot process wants — one that
// calls the runner itself and lets an out-of-band enqueue (a task report, a
// due compaction) run where it was made. An item whose arc lease is held is
// not retried, the way MemWorkQueue retries it; the holder's run covers it.
type DirectWorkQueue struct {
	mu          sync.Mutex
	arcs        common.ArcRunner
	compactions common.CompactionRunner
}

// NewDirectWorkQueue returns a direct queue with no runners yet; SetRunners
// (or a Consume call) installs them before the first item can be worked.
func NewDirectWorkQueue() *DirectWorkQueue {
	return &DirectWorkQueue{}
}

// SetRunners installs the workers items are run on.
func (q *DirectWorkQueue) SetRunners(arcs common.ArcRunner, compactions common.CompactionRunner) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.arcs = arcs
	q.compactions = compactions
}

// Enqueue works the arc item inline and returns what the run returned.
func (q *DirectWorkQueue) Enqueue(ctx context.Context, ref common.ArcRef, agentID string, triggerSeq int) error {
	q.mu.Lock()
	arcs := q.arcs
	q.mu.Unlock()
	if arcs == nil {
		return errors.New("the direct queue has no arc runner")
	}
	_, err := arcs.Work(ctx, ref, agentID, triggerSeq)
	return err
}

// EnqueueCompaction works the compaction inline. With no compaction runner the
// request is left standing in the log, as with any queue nobody serves.
func (q *DirectWorkQueue) EnqueueCompaction(ctx context.Context, sessionID, requestID, agentID string) error {
	q.mu.Lock()
	compactions := q.compactions
	q.mu.Unlock()
	if compactions == nil {
		return nil
	}
	_, err := compactions.Work(ctx, sessionID, requestID, agentID)
	return err
}

// StartCompaction works the compaction inline, satisfying the agent's
// CompactionStarter.
func (q *DirectWorkQueue) StartCompaction(ctx context.Context, sessionID, requestID, agentID string) {
	_ = q.EnqueueCompaction(ctx, sessionID, requestID, agentID)
}

// Consume installs the runners and then waits for the context to end: the
// queue never spawns a goroutine, so a caller that runs everything inline does
// not have to call this at all.
func (q *DirectWorkQueue) Consume(ctx context.Context, arcs common.ArcRunner, compactions common.CompactionRunner) error {
	q.SetRunners(arcs, compactions)
	<-ctx.Done()
	return nil
}
