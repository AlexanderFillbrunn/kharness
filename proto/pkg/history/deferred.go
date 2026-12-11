package history

import (
	"errors"
	"fmt"

	"fillbrunn.ai/kube-agent/proto/pkg/events"
)

// applyDeferredToolsDelta records one change to the session's deferred-tool
// set on the arc the search_tools or remove_tools call ran in. The event
// correlates to that arc, but the change itself is session-level: every user
// message opens a new arc, and the change stays in force for the arcs that
// follow. The fold keeps the records in order, so the active set is derived
// by applying them strictly in sequence — an activation and a withdrawal of
// the same name in one arc cancel out in the order they happened.
func (h *History) applyDeferredToolsDelta(ev *events.Event, state *FoldState) error {
	pl, ok := ev.Payload.(events.DeferredToolsDeltaPayload)
	if !ok {
		return errors.New("expected payload type to be DeferredToolsDeltaPayload")
	}
	if ev.CorrelationID == nil {
		return fmt.Errorf("event %q of type %q has no correlation ID", ev.ID, ev.Typ)
	}
	arc, ok := state.arcs[*ev.CorrelationID]
	if !ok {
		return fmt.Errorf("no arc with ID=%s found for deferred tools delta", *ev.CorrelationID)
	}
	arc.DeferredToolChanges = append(arc.DeferredToolChanges, DeferredToolChange{
		Seq:         ev.Seq,
		Activated:   pl.Activated,
		Deactivated: pl.Deactivated,
	})
	return nil
}
