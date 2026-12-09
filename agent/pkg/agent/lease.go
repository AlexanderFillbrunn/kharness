package agent

import (
	"context"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

// ArcLease keeps two runs off one arc.
type ArcLease interface {
	// Acquire takes the arc. ok is false when somebody else holds it, which
	// is not a failure: the caller leaves the arc to them and the arc is owed
	// a run.
	//
	// An error means the lease could not be reached, and the caller learns
	// nothing about who holds the arc. The two have to be told apart, since a
	// caller that read an unreachable lock service as "nobody holds it" would
	// run the arc twice.
	//
	// Nothing here expires a lease or fences a writer. A holder that dies
	// holds the arc until whatever granted it decides otherwise, and a holder
	// whose lease expired goes on writing, because common.EventPersistor has no way
	// to say what the writer expected the log to look like.
	Acquire(ctx context.Context, ref common.ArcRef) (release func(), ok bool, err error)
}

// The in-process implementation is inmeminfra.MemArcLease; a multi-process one
// lives with the rest of the infra (e.g. redisinfra).

// SessionLease keeps two workers off one session's compaction. It is scoped
// to the session, not to the item: the first handler to take any compaction
// item for the session excludes every other worker from computing one for it.
type SessionLease interface {
	Acquire(ctx context.Context, sessionID string) (release func(), ok bool, err error)
}

// The in-process implementation is inmeminfra.MemSessionLease.
