package inmeminfra

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

func TestMemCancelsNotifiesOnlyTheCancelledArc(t *testing.T) {
	cancels := NewMemCancels()
	ctx := context.Background()
	mine, stopMine := cancels.Watch(ctx, common.ArcRef{SessionID: "s", ArcID: "arc-1"})
	defer stopMine()
	theirs, stopTheirs := cancels.Watch(ctx, common.ArcRef{SessionID: "s", ArcID: "arc-2"})
	defer stopTheirs()

	if err := cancels.NotifyCancel(ctx, common.ArcRef{SessionID: "s", ArcID: "arc-1"}); err != nil {
		t.Fatalf("NotifyCancel: %v", err)
	}
	select {
	case <-mine:
	case <-time.After(time.Second):
		t.Error("the cancelled arc's watcher was not told")
	}
	select {
	case <-theirs:
		t.Error("another arc's watcher was told")
	default:
	}
}

// A watcher that stops after the cancel must not close a channel twice, and
// one that stops before it must not be told at all.
func TestMemCancelsStoppingAWatchIsSafeEitherSideOfTheCancel(t *testing.T) {
	cancels := NewMemCancels()
	ctx := context.Background()
	ref := common.ArcRef{SessionID: "s", ArcID: "arc-1"}

	_, stopFirst := cancels.Watch(ctx, ref)
	if err := cancels.NotifyCancel(ctx, ref); err != nil {
		t.Fatalf("NotifyCancel: %v", err)
	}
	stopFirst()

	left, stopSecond := cancels.Watch(ctx, ref)
	stopSecond()
	if err := cancels.NotifyCancel(ctx, ref); err != nil {
		t.Fatalf("NotifyCancel: %v", err)
	}
	select {
	case <-left:
		t.Error("a watch that was stopped was still told")
	default:
	}
}

func TestMemArcLeaseExcludesTheHolderOnly(t *testing.T) {
	lease := NewMemArcLease()
	ctx := context.Background()
	ref := common.ArcRef{SessionID: "s", ArcID: "a"}

	release, ok, err := lease.Acquire(ctx, ref)
	if err != nil || !ok {
		t.Fatalf("first acquire = ok %v, err %v", ok, err)
	}
	if _, ok, _ := lease.Acquire(ctx, ref); ok {
		t.Fatal("second acquire of a held arc succeeded")
	}
	release()
	if _, ok, _ := lease.Acquire(ctx, ref); !ok {
		t.Fatal("acquire after release failed")
	}
	// A different arc is unaffected.
	if _, ok, _ := lease.Acquire(ctx, common.ArcRef{SessionID: "s", ArcID: "b"}); !ok {
		t.Fatal("acquire of another arc failed while one is held")
	}
}

func TestMemSessionLeaseIsScopedToTheSession(t *testing.T) {
	lease := NewMemSessionLease()
	ctx := context.Background()
	release, ok, _ := lease.Acquire(ctx, "s1")
	if !ok {
		t.Fatal("first acquire failed")
	}
	if _, ok, _ := lease.Acquire(ctx, "s1"); ok {
		t.Fatal("second acquire of a held session succeeded")
	}
	if _, ok, _ := lease.Acquire(ctx, "s2"); !ok {
		t.Fatal("acquire of another session failed")
	}
	release()
	if _, ok, _ := lease.Acquire(ctx, "s1"); !ok {
		t.Fatal("acquire after release failed")
	}
}

// recordingRunner records the work items a consumer dispatches to it.
type recordingRunner struct {
	mu      sync.Mutex
	arcRuns []common.ArcRef
	comps   []string
	// held, when set, makes Work report the lease as held for that ref the
	// first holdTries times, to exercise the retry path.
	held      map[common.ArcRef]int
	holdTries int
	fail      error
}

func (r *recordingRunner) Work(_ context.Context, ref common.ArcRef, _ string, _ int) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fail != nil {
		return false, r.fail
	}
	if r.held != nil && r.held[ref] > 0 {
		r.held[ref]--
		return false, nil
	}
	r.arcRuns = append(r.arcRuns, ref)
	return true, nil
}

func (r *recordingRunner) WorkCompaction(_ context.Context, sessionID, requestID, _ string) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.comps = append(r.comps, sessionID+"/"+requestID)
	return true, nil
}

// adapts recordingRunner to CompactionRunner
type compRunner struct{ r *recordingRunner }

func (c compRunner) Work(ctx context.Context, sessionID, requestID, agentID string) (bool, error) {
	return c.r.WorkCompaction(ctx, sessionID, requestID, agentID)
}

func TestMemWorkQueueDispatchesByKind(t *testing.T) {
	q := NewMemWorkQueue()
	q.retry = time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	arcs := &recordingRunner{}
	comps := compRunner{arcs}
	done := make(chan struct{})
	q.OnSettled = func(common.WorkItem, error) {
		arcs.mu.Lock()
		n := len(arcs.arcRuns) + len(arcs.comps)
		arcs.mu.Unlock()
		if n == 2 {
			close(done)
		}
	}
	go func() { _ = q.Consume(ctx, arcs, comps) }()

	if err := q.Enqueue(ctx, common.ArcRef{SessionID: "s", ArcID: "a1"}, "agent", 3); err != nil {
		t.Fatal(err)
	}
	if err := q.EnqueueCompaction(ctx, "s", "req-1", "agent"); err != nil {
		t.Fatal(err)
	}

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("items were not served")
	}
	arcs.mu.Lock()
	defer arcs.mu.Unlock()
	if len(arcs.arcRuns) != 1 || arcs.arcRuns[0].ArcID != "a1" {
		t.Fatalf("arc runs = %v", arcs.arcRuns)
	}
	if len(arcs.comps) != 1 || arcs.comps[0] != "s/req-1" {
		t.Fatalf("compactions = %v", arcs.comps)
	}
}

// An item whose lease is held is retried, not dropped, and the trigger seq
// travels with it.
func TestMemWorkQueueRetriesHeldItems(t *testing.T) {
	q := NewMemWorkQueue()
	q.retry = time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	arcs := &recordingRunner{held: map[common.ArcRef]int{{SessionID: "s", ArcID: "a1"}: 2}, holdTries: 2}
	settled := make(chan common.WorkItem, 1)
	q.OnSettled = func(item common.WorkItem, err error) {
		if err != nil {
			t.Errorf("settled with error: %v", err)
		}
		settled <- item
	}
	go func() { _ = q.Consume(ctx, arcs, nil) }()

	if err := q.Enqueue(ctx, common.ArcRef{SessionID: "s", ArcID: "a1"}, "agent", 7); err != nil {
		t.Fatal(err)
	}
	select {
	case item := <-settled:
		if item.TriggerSeq != 7 {
			t.Fatalf("settled item trigger = %d, want 7", item.TriggerSeq)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("held item was never settled")
	}
	arcs.mu.Lock()
	defer arcs.mu.Unlock()
	if len(arcs.arcRuns) != 1 {
		t.Fatalf("arc runs = %d, want 1 after two held retries", len(arcs.arcRuns))
	}
}

// A failing item is reported through OnSettled and dropped, not retried
// forever.
func TestMemWorkQueueReportsFailureAndDrops(t *testing.T) {
	q := NewMemWorkQueue()
	q.retry = time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	boom := errors.New("boom")
	arcs := &recordingRunner{fail: boom}
	settled := make(chan error, 1)
	q.OnSettled = func(_ common.WorkItem, err error) { settled <- err }
	go func() { _ = q.Consume(ctx, arcs, nil) }()

	if err := q.Enqueue(ctx, common.ArcRef{SessionID: "s", ArcID: "a1"}, "agent", 1); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-settled:
		if !errors.Is(err, boom) {
			t.Fatalf("settled err = %v, want boom", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("failed item was never reported")
	}
}

// Consume returns on cancel only after the in-flight item has finished: the
// cancel drains the queue rather than abandoning a run mid-flight.
func TestMemWorkQueueConsumeDrainsOnCancel(t *testing.T) {
	q := NewMemWorkQueue()
	q.retry = time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())

	arcs := &blockingRunner{started: make(chan struct{}), release: make(chan struct{})}
	consumeDone := make(chan error, 1)
	go func() { consumeDone <- q.Consume(ctx, arcs, nil) }()

	if err := q.Enqueue(ctx, common.ArcRef{SessionID: "s", ArcID: "a1"}, "agent", 1); err != nil {
		t.Fatal(err)
	}
	<-arcs.started
	cancel()

	// While the in-flight item is still blocked, Consume must not return.
	select {
	case <-consumeDone:
		t.Fatal("Consume returned while an item was still in flight")
	case <-time.After(100 * time.Millisecond):
	}
	close(arcs.release)
	select {
	case err := <-consumeDone:
		if err != nil {
			t.Fatalf("Consume: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Consume did not return after cancel and drain")
	}
}

type blockingRunner struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (r *blockingRunner) Work(_ context.Context, _ common.ArcRef, _ string, _ int) (bool, error) {
	r.once.Do(func() { close(r.started) })
	<-r.release
	return true, nil
}

// NoopLease always grants: it is for a caller that serializes Work itself
// (a one-shot CLI), where a real lease could never be contended.
func TestNoopLeaseAlwaysGrants(t *testing.T) {
	lease := NoopLease{}
	ref := common.ArcRef{SessionID: "s", ArcID: "a"}
	release1, ok1, err := lease.Acquire(context.Background(), ref)
	if err != nil || !ok1 {
		t.Fatalf("first acquire = ok %v, err %v", ok1, err)
	}
	release2, ok2, _ := lease.Acquire(context.Background(), ref)
	if !ok2 {
		t.Fatal("second acquire of the same arc was refused; NoopLease must always grant")
	}
	release1()
	release2() // must be a safe no-op
}

func TestNoopSessionLeaseAlwaysGrants(t *testing.T) {
	lease := NoopSessionLease{}
	r1, ok1, _ := lease.Acquire(context.Background(), "s")
	r2, ok2, _ := lease.Acquire(context.Background(), "s")
	if !ok1 || !ok2 {
		t.Fatal("NoopSessionLease refused an acquire")
	}
	r1()
	r2()
}

func TestDirectWorkQueueWorksItemsInline(t *testing.T) {
	q := NewDirectWorkQueue()
	arcs := &recordingRunner{}
	comps := compRunner{arcs}
	q.SetRunners(arcs, comps)

	// Enqueue works the item before it returns: no consumer, no goroutine.
	if err := q.Enqueue(context.Background(), common.ArcRef{SessionID: "s", ArcID: "a1"}, "agent", 3); err != nil {
		t.Fatal(err)
	}
	if len(arcs.arcRuns) != 1 || arcs.arcRuns[0].ArcID != "a1" {
		t.Fatalf("arc runs = %v, want a1 worked inline", arcs.arcRuns)
	}
	if err := q.EnqueueCompaction(context.Background(), "s", "req-1", "agent"); err != nil {
		t.Fatal(err)
	}
	if len(arcs.comps) != 1 || arcs.comps[0] != "s/req-1" {
		t.Fatalf("compactions = %v, want req-1 worked inline", arcs.comps)
	}

	// Consume only registers the runners and waits out the context.
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- q.Consume(ctx, arcs, comps) }()
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Consume = %v, want nil", err)
	}
}

func TestDirectWorkQueueWithoutRunners(t *testing.T) {
	q := NewDirectWorkQueue()
	if err := q.Enqueue(context.Background(), common.ArcRef{SessionID: "s", ArcID: "a"}, "agent", 0); err == nil {
		t.Error("Enqueue with no arc runner accepted")
	}
	// A compaction with no runner is left standing, not an error.
	if err := q.EnqueueCompaction(context.Background(), "s", "r", "agent"); err != nil {
		t.Errorf("EnqueueCompaction with no compaction runner = %v, want nil (left standing)", err)
	}
}
