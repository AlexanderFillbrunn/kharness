// Package inmeminfra holds the in-memory implementations of the contracts in
// proto/pkg/common: the event log, the work queue, leases, cancels, the token
// and hint brokers, and media. They serve tests and single-process tools (a
// CLI), never a service — use pginfra or redisinfra where state is shared.
// The interfaces they satisfy stay in proto; this module only ever depends
// on proto, never the reverse.
package inmeminfra

import (
	"context"
	"sync"
	"time"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

// MemStore is an in-memory EventPersistor and EventSource. The log lives in
// one process, so it serves tests and single-process tools, never a service:
// use pginfra (or redisinfra) where the log is shared.
type MemStore struct {
	mu        sync.Mutex
	logs      map[string][]*events.Event
	snapshots map[string]*common.Snapshot
}

// NewMemStore returns an empty in-memory log store.
func NewMemStore() *MemStore {
	return &MemStore{logs: map[string][]*events.Event{}, snapshots: map[string]*common.Snapshot{}}
}

// Persist appends the events in order, assigning each the session's next seq:
// one above the highest seq already in the log, so a log seeded with events
// whose seqs do not start at 1 still gets a fresh one.
func (m *MemStore) Persist(_ context.Context, evs ...*events.Event) ([]*events.Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]*events.Event, 0, len(evs))
	for _, ev := range evs {
		cp := *ev
		log := m.logs[ev.SessionID]
		cp.Seq = maxSeq(log) + 1
		if cp.ID == "" {
			cp.ID = common.NewEventID()
		}
		if cp.Timestamp.IsZero() {
			cp.Timestamp = time.Now()
		}
		m.logs[ev.SessionID] = append(log, &cp)
		out = append(out, &cp)
	}
	return out, nil
}

// maxSeq returns the highest seq in a log, or -1 for an empty one.
func maxSeq(log []*events.Event) int {
	max := -1
	for _, ev := range log {
		if ev.Seq > max {
			max = ev.Seq
		}
	}
	return max
}

// SaveSnapshot keeps the fold with the highest LastSeq, never one beyond the
// log.
func (m *MemStore) SaveSnapshot(_ context.Context, sessionID string, fold *history.History) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	snap := &common.Snapshot{SessionID: sessionID, SavedAt: time.Now(), Fold: fold}
	if old := m.snapshots[sessionID]; old == nil || old.Seq() <= snap.Seq() {
		if last := len(m.logs[sessionID]); snap.Seq() > last {
			return nil // beyond the log: refused silently, as any store does
		}
		m.snapshots[sessionID] = snap
	}
	return nil
}

// GetEventsForSession returns the session's log, or the stored snapshot plus
// the tail above it when asked for snapshots. ReadOptions.After and .Limit
// page the returned events.
func (m *MemStore) GetEventsForSession(_ context.Context, sessionID string, opts common.ReadOptions) (*common.Snapshot, []*events.Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	all := append([]*events.Event(nil), m.logs[sessionID]...)
	if opts.UseSnapshots {
		if snap := m.snapshots[sessionID]; snap != nil {
			return snap, page(eventsAbove(all, snap.Seq()), opts.After, opts.Limit), nil
		}
	}
	return nil, page(all, opts.After, opts.Limit), nil
}

// GetEventsForArc selects the events one arc is run from, exactly as any
// store does, via SelectArcEvents.
func (m *MemStore) GetEventsForArc(ctx context.Context, ref common.ArcRef, opts common.ReadOptions) (*common.Snapshot, []*events.Event, error) {
	snap, all, err := m.GetEventsForSession(ctx, ref.SessionID, opts)
	if err != nil {
		return nil, nil, err
	}
	selected, err := common.SelectArcEvents(all, ref, snap)
	if err != nil {
		return nil, nil, err
	}
	return snap, selected, nil
}

// TaskState reads one task's state from the session log.
func (m *MemStore) TaskState(_ context.Context, sessionID, taskID string) (*common.TaskState, error) {
	m.mu.Lock()
	all := append([]*events.Event(nil), m.logs[sessionID]...)
	m.mu.Unlock()
	return common.TaskStateOf(sessionID, taskID, all), nil
}

// Cancelled returns the cancel recorded against an arc, or nil where there is
// none.
func (m *MemStore) Cancelled(_ context.Context, ref common.ArcRef) (*events.Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, ev := range m.logs[ref.SessionID] {
		if ev.Typ == events.CancelEventType && correlatesTo(ev, ref.ArcID) {
			return ev, nil
		}
	}
	return nil, nil
}

// CancelledTask returns the task-addressed cancel recorded against the task
// named — a CANCEL whose correlation ID is the task ID — or nil where there is
// none.
func (m *MemStore) CancelledTask(_ context.Context, sessionID, taskID string) (*events.Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, ev := range m.logs[sessionID] {
		if ev.Typ == events.CancelEventType && correlatesTo(ev, taskID) {
			return ev, nil
		}
	}
	return nil, nil
}

func correlatesTo(ev *events.Event, arcID string) bool {
	return ev.CorrelationID != nil && *ev.CorrelationID == arcID
}

func eventsAbove(all []*events.Event, seq int) []*events.Event {
	var out []*events.Event
	for _, ev := range all {
		if ev.Seq > seq {
			out = append(out, ev)
		}
	}
	return out
}

// page applies ReadOptions.After/Limit to an in-order event list. After=0
// (the zero value, "from the start") must not filter anything, whatever seq
// base the store uses; only a positive After floors the read.
func page(all []*events.Event, after, limit int) []*events.Event {
	var out []*events.Event
	for _, ev := range all {
		if ev.Seq <= after {
			continue
		}
		if limit > 0 && len(out) >= limit {
			break
		}
		out = append(out, ev)
	}
	return out
}
