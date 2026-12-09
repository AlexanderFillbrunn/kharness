package agent

import (
	"context"
	"errors"
	"testing"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

// recordingEnqueuer records the compaction enqueues and fails when told to.
type recordingEnqueuer struct {
	calls [][3]string
	err   error
}

func (e *recordingEnqueuer) EnqueueCompaction(_ context.Context, sessionID, requestID, agentID string) error {
	e.calls = append(e.calls, [3]string{sessionID, requestID, agentID})
	return e.err
}

// The starter over a queue enqueues the compaction and returns immediately;
// an enqueue error is discarded, since the starter's contract has no way to
// report it.
func TestEnqueueStarterEnqueuesAndDiscardsTheError(t *testing.T) {
	e := &recordingEnqueuer{err: errors.New("queue full")}
	starter := NewEnqueueStarter(e)
	starter.StartCompaction(context.Background(), "s1", "req-1", "a1")
	if len(e.calls) != 1 || e.calls[0] != [3]string{"s1", "req-1", "a1"} {
		t.Fatalf("enqueues = %v, want one call for (s1, req-1, a1)", e.calls)
	}
}

var _ common.CompactionEnqueuer = (*recordingEnqueuer)(nil)
