// Package common holds the contracts shared by every service in the system:
// the agent worker that runs arcs, and the producers — the user-message
// ingress and the task controllers — that write events into the log and work
// items into the queue.
//
// It holds types and interfaces only, plus the persistor chain every writer
// shares. It has no behavior of its own beyond that plumbing, so the agent
// package can depend on it without depending on any producer, and a producer
// can depend on it without depending on the agent.
package common

import (
	"fmt"
	"strings"
)

// SourceSeparator separates a source name from an item name in a full
// "<source>/<name>" reference: tool, skill and task names are all
// "<source><SourceSeparator><name>", and routing matches on the source
// prefix. Vendors restrict the characters allowed in tool names, so this is
// the single place the separator is defined.
const SourceSeparator = "/"

// SplitRef splits a "<source>/<name>" reference on the first separator. A
// ref without one is an error, never a guess.
func SplitRef(ref string) (source, name string, err error) {
	source, name, ok := strings.Cut(ref, SourceSeparator)
	if !ok || source == "" || name == "" {
		return "", "", fmt.Errorf("catalog: %q is not a \"<source>/<name>\" reference", ref)
	}
	return source, name, nil
}

// ArcRef names one arc well enough to find it from any process. An arc ID is
// unique on its own, but nothing that stores, locks or routes by arc can be
// partitioned by session without being told the session as well, and a worker
// claiming arcs off a shared queue has no other way to learn it.
type ArcRef struct {
	SessionID string
	ArcID     string
}

func (r ArcRef) String() string { return r.SessionID + "/" + r.ArcID }

// TaskRef names one running task well enough to reach it from any process.
// ID alone is the task's identity; the session is where its log lives.
type TaskRef struct {
	// SessionID is the session whose log holds the task. A report naming a
	// task reads that session's log, so the session has to travel with the ID.
	SessionID string

	// ID identifies the task in the log: the ID of its invoke event.
	ID string
}

// TaskAddress reaches a running task at its runner, for the outbound calls
// that reach a task where it runs: cancel, input. The log's TaskRef stays the
// inbound identity (reports resolve a vendor ID to it through the log); this
// is the runner-facing address on top of it.
type TaskAddress struct {
	// SessionID is the session whose log holds the task, as in TaskRef.
	SessionID string

	// ExternalRef is the task's ASYNC_TASK_LAUNCH_RESULT external_ref: the
	// vendor's ID when the runner assigned one, ours when it took ours — so
	// one field addresses any runner. It is copied from the log at the call
	// site, never stored; the launch-result event is the record.
	ExternalRef string

	// Name is the task's kind name ("<source>/<name>"), copied from the log at
	// the call site. A composite controller routes on it: the longest matching
	// source prefix names the controller that reaches the task.
	Name string
}

// WorkItem is one unit of work on the queue: an arc, named, and the agent
// that is to work it. Producers push items when they write an opening event;
// the agent worker pops them.
// Work item kinds. The zero value of Kind is an arc item, so an entry written
// before kinds existed still reads as the arc it names.
const (
	WorkItemKindArc        = "arc"
	WorkItemKindCompaction = "compaction"
)

type WorkItem struct {
	SessionID string `json:"session_id"`
	ArcID     string `json:"arc_id"`
	AgentID   string `json:"agent_id"`

	// Kind says what the item is: an arc run (the default, also for entries
	// written before kinds existed) or a compaction. A compaction item names
	// no arc; it names the COMPACTION_REQUESTED event whose watermark the
	// compaction is to reach.
	Kind string `json:"kind,omitempty"`

	// RequestID is the ID of the COMPACTION_REQUESTED event a compaction item
	// serves. Empty for arc items.
	RequestID string `json:"request_id,omitempty"`

	// TriggerSeq is the seq of the event that caused this item: the write
	// that owes the arc a run. The worker fires the continuation hook for
	// exactly this event, resolved from the log or the fold by seq. Zero for
	// items no single event caused, like the ones a landed compaction
	// releases an arc with.
	TriggerSeq int `json:"trigger_seq,omitempty"`
}

// Ref returns the arc the item names. It is meaningless for a compaction item.
func (i WorkItem) Ref() ArcRef { return ArcRef{SessionID: i.SessionID, ArcID: i.ArcID} }

// IsCompaction reports whether the item is a compaction rather than an arc run.
func (i WorkItem) IsCompaction() bool { return i.Kind == WorkItemKindCompaction }
