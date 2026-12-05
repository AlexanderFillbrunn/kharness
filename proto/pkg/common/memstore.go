package common

import (
	"context"
	"sync"
	"time"

	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

// MemStore is an in-memory EventPersistor and EventSource. The log lives in
// one process, so it serves tests and single-process tools, never a service:
// use pginfra (or redisinfra) where the log is shared.
type MemStore struct {
	mu        sync.Mutex
	logs      map[string][]*events.Event
	snapshots map[string]*Snapshot
}

// NewMemStore returns an empty in-memory log store.
func NewMemStore() *MemStore {
	return &MemStore{logs: map[string][]*events.Event{}, snapshots: map[string]*Snapshot{}}
}

// Persist appends the events in order, assigning each the session's next seq.
func (m *MemStore) Persist(_ context.Context, evs ...*events.Event) ([]*events.Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]*events.Event, 0, len(evs))
	for _, ev := range evs {
		cp := *ev
		log := m.logs[ev.SessionID]
		cp.Seq = len(log) + 1
		if cp.ID == "" {
			cp.ID = NewEventID()
		}
		if cp.Timestamp.IsZero() {
			cp.Timestamp = time.Now()
		}
		m.logs[ev.SessionID] = append(log, &cp)
		out = append(out, &cp)
	}
	return out, nil
}

// SaveSnapshot keeps the fold with the highest LastSeq, never one beyond the
// log.
func (m *MemStore) SaveSnapshot(_ context.Context, sessionID string, fold *history.History) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	snap := &Snapshot{SessionID: sessionID, SavedAt: time.Now(), Fold: fold}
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
func (m *MemStore) GetEventsForSession(_ context.Context, sessionID string, opts ReadOptions) (*Snapshot, []*events.Event, error) {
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
func (m *MemStore) GetEventsForArc(ctx context.Context, ref ArcRef, opts ReadOptions) (*Snapshot, []*events.Event, error) {
	snap, all, err := m.GetEventsForSession(ctx, ref.SessionID, opts)
	if err != nil {
		return nil, nil, err
	}
	selected, err := SelectArcEvents(all, ref, snap)
	if err != nil {
		return nil, nil, err
	}
	return snap, selected, nil
}

// TaskState reads one task's state from the session log.
func (m *MemStore) TaskState(_ context.Context, sessionID, taskID string) (*TaskState, error) {
	m.mu.Lock()
	all := append([]*events.Event(nil), m.logs[sessionID]...)
	m.mu.Unlock()
	return TaskStateOf(sessionID, taskID, all), nil
}

// Cancelled returns the cancel recorded against an arc, or nil where there is
// none.
func (m *MemStore) Cancelled(_ context.Context, ref ArcRef) (*events.Event, error) {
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
		if after > 0 && ev.Seq <= after {
			continue
		}
		if limit > 0 && len(out) >= limit {
			break
		}
		out = append(out, ev)
	}
	return out
}
