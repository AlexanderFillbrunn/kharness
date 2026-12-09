package agent

import (
	"context"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

// This file holds the worker's half of cancellation: how a running arc is told
// it has been cancelled while it is mid-tool or mid-stream. The write-path
// guard — common.GuardCancellation, common.CancelSource, common.ErrCancelled — lives in common,
// since producers write through it too.

// CancelNotifier tells watchers that an arc has been cancelled.
//
// It is best effort, and a failure here does not fail the cancel: the record
// is in the log, and the guard stops the run at its next step whatever happens
// to the notification.
type CancelNotifier interface {
	NotifyCancel(ctx context.Context, ref common.ArcRef) error
}

// CancelWatcher reports that an arc has been cancelled, as soon as it can.
//
// It is what reaches work already under way, which the guard cannot: a tool
// handler selecting on its context, or a model stream mid-token. Without it
// those run to the end and their cost is spent whatever the log says.
//
// Nothing it promises is relied on. A notification that never arrives costs
// time and money, never correctness.
type CancelWatcher interface {
	// Watch returns a channel that is closed when the arc is cancelled, and a
	// stop to call once the caller is done with the arc. A watcher that
	// cannot subscribe returns a channel nobody will close, because the run
	// has to go on either way.
	Watch(ctx context.Context, ref common.ArcRef) (cancelled <-chan struct{}, stop func())
}

// The in-process implementation of both halves is inmeminfra.MemCancels; a
// multi-process one lives with the rest of the infra (e.g. redisinfra).
