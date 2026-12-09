package ready

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

// QueueWorkerPool is a pre-built worker that consumes a queue and works it: a
// pool of general-purpose inner workers — each its own agent loop with its own
// ArcWorker and CompactionWorker — served by goroutines consuming the queue
// given. Unlike PooledAgent it offers no ingress of its own: no Ask, Report or
// interrupt answering. Producers persist and enqueue onto the queue themselves
// (common.WorkEnqueuer), task runners attach their own ingress, and every
// piece of infrastructure — the queue, the store, the leases, the cancel
// watcher — is supplied by the caller, so an in-memory queue serves a test and
// a redisinfra one serves a deployment the same way.
//
// The constructor starts the pool; Stop shuts it down and waits for the
// in-flight items to finish, so a pool that is never stopped leaks its
// workers.
type QueueWorkerPool struct {
	core  *core
	queue common.WorkQueue

	poolCtx     context.Context
	stopPool    context.CancelFunc
	wg          sync.WaitGroup
	mu          sync.Mutex
	consumeErrs []error
	stopped     bool
}

// NewQueueWorkerPool builds the pool the spec describes over the queue and the
// parts given: workers inner workers, each with its own agent loop, arc worker
// and compaction worker, consuming queue in parallel. The leases and the
// cancel watcher are the caller's — inmeminfra's for one process, redisinfra's
// for a deployment; a nil cancels runs without cancel watching. The model is a
// ModelResolver: every run resolves its client per session, with the session
// media store minted from the provider given. Compaction is served when the
// spec names a compaction method. A nil queue, arc lease or session lease, a
// nil store, a spec naming no model, a nil model resolver, a nil media
// provider or a worker count below one is refused.
func NewQueueWorkerPool(ctx context.Context, queue common.WorkQueue, store Store, spec Spec, models agent.ModelResolver, media common.MediaStoreProvider, arcLease agent.ArcLease, sessionLease agent.SessionLease, cancels agent.CancelWatcher, workers int, opts ...Option) (*QueueWorkerPool, error) {
	if queue == nil {
		return nil, errors.New("a queue worker pool needs a queue")
	}
	if arcLease == nil {
		return nil, errors.New("a queue worker pool needs an arc lease")
	}
	if sessionLease == nil {
		return nil, errors.New("a queue worker pool needs a session lease")
	}
	if workers <= 0 {
		return nil, fmt.Errorf("a queue worker pool needs at least one worker, got %d", workers)
	}
	c, err := newCore(ctx, store, spec, "", models, media, opts...)
	if err != nil {
		return nil, err
	}
	c.watcher = cancels
	c.arcLease = arcLease
	c.sessionLease = sessionLease

	starter, ok := queue.(agent.CompactionStarter)
	if !ok {
		starter = enqueueStarter{queue}
	}

	// Every inner worker is built before any of them starts, so a worker
	// that does not build leaves no goroutine behind. Each is
	// general-purpose: its own loop, arc worker and compaction worker serve
	// whatever item the queue hands it.
	arcWorkers := make([]*agent.ArcWorker, workers)
	compactors := make([]*agent.CompactionWorker, workers)
	agentOpts := specAgentOpts(spec, c.hooks)
	for i := 0; i < workers; i++ {
		ag, err := agent.NewAgentLoop(buildConfig(spec), spec.Tools, agentOpts...)
		if err != nil {
			return nil, err
		}
		arcWorkers[i], err = c.arcWorker(starter, agent.NewFixedResolver(ag), arcLease)
		if err != nil {
			return nil, err
		}
		compactors[i], err = c.compactionWorker(queue)
		if err != nil {
			return nil, err
		}
	}

	p := &QueueWorkerPool{core: c, queue: queue}
	p.poolCtx, p.stopPool = context.WithCancel(context.Background())
	for i := 0; i < workers; i++ {
		p.wg.Add(1)
		go func(i int) {
			defer p.wg.Done()
			var compactions common.CompactionRunner
			if compactors[i] != nil {
				compactions = compactors[i]
			}
			if err := queue.Consume(p.poolCtx, arcWorkers[i], compactions); err != nil {
				p.mu.Lock()
				p.consumeErrs = append(p.consumeErrs, err)
				p.mu.Unlock()
			}
		}(i)
	}
	return p, nil
}

// Stop shuts the pool down: it cancels the consumers' context and waits for
// them to return, which for the queue waits for the in-flight items to
// finish. It returns the consumers' errors, if any. Stop is idempotent.
func (p *QueueWorkerPool) Stop() error {
	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return errors.Join(p.consumeErrs...)
	}
	p.stopped = true
	p.mu.Unlock()
	p.stopPool()
	p.wg.Wait()
	p.mu.Lock()
	defer p.mu.Unlock()
	return errors.Join(p.consumeErrs...)
}

// enqueueStarter adapts a queue's CompactionEnqueuer to the agent's
// CompactionStarter: the compaction is enqueued, never awaited.
type enqueueStarter struct{ common.CompactionEnqueuer }

func (s enqueueStarter) StartCompaction(ctx context.Context, sessionID, requestID, agentID string) {
	_ = s.EnqueueCompaction(ctx, sessionID, requestID, agentID)
}
