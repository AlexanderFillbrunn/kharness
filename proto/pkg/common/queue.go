package common

import "context"

// WorkEnqueuer is the sliver of the work queue a producer needs: after an
// opening event is persisted, the new arc becomes a work item in the same
// queue user arcs are served from. Work items interleave in arrival order
// across arcs and users; the per-arc lease serializes the runs of one arc.
//
// The enqueue is the producer's, never the agent's: the agent worker only
// ever takes items off the queue. The one exception is the compaction item,
// which the arc worker's compaction starter enqueues when a run reports one
// due — see CompactionEnqueuer.
type WorkEnqueuer interface {
	// Enqueue adds an item for the arc named to the queue. triggerSeq is the
	// seq of the persisted event that caused the run, carried on the item so
	// the worker can fire the continuation hook for exactly that event; zero
	// when no single event caused it.
	Enqueue(ctx context.Context, ref ArcRef, agentID string, triggerSeq int) error
}

// CompactionEnqueuer is the sliver of the work queue a compaction starter
// needs: when a run reports a due compaction, the worker hands the compaction
// to the queue as a work item of its own kind, served by the compaction
// worker rather than the arc worker. The agent's own loop never sees this —
// it only writes COMPACTION_REQUESTED and calls its notification hook.
type CompactionEnqueuer interface {
	EnqueueCompaction(ctx context.Context, sessionID, requestID, agentID string) error
}

// ArcRunner is the shape of the arc worker's Work, which a queue's consumer
// calls on every arc item it claims. It is an interface so a queue serves the
// worker without depending on how one is built, and so a test can run the
// queue against a runner that is not an agent.
type ArcRunner interface {
	Work(ctx context.Context, ref ArcRef, agentID string, triggerSeq int) (worked bool, err error)
}

// CompactionRunner is the shape of the compaction worker's Work, which the
// consumer calls on every compaction item it claims. A compaction item names
// no arc: it names the session and the COMPACTION_REQUESTED event being
// served.
type CompactionRunner interface {
	Work(ctx context.Context, sessionID, requestID, agentID string) (worked bool, err error)
}

// WorkQueue is the queue that delivers the runs a write owes an arc, and the
// compactions a due round owes a session. Every write that changes what an
// arc has to do must be followed by a run of that arc, and no trigger may be
// lost, so an enqueue must not fail silently and a consume must not drop an
// item it could not work.
type WorkQueue interface {
	WorkEnqueuer
	CompactionEnqueuer

	// Consume claims items and runs the workers over them, until the context
	// is cancelled or the queue cannot go on: arc items go to arcs,
	// compaction items to compactions. A nil compactions serves no compaction
	// and leaves those items pending for a consumer that does. It returns
	// only when there is nothing left to consume with.
	Consume(ctx context.Context, arcs ArcRunner, compactions CompactionRunner) error
}
