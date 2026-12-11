package history

import (
	"errors"
	"fmt"

	"fillbrunn.ai/kube-agent/proto/pkg/events"
)

// applyActivateDeferredTools records that deferred tools were declared to the
// model. The event correlates to the arc the search_tools call ran in, but the
// activation is session-level: every user message opens a new arc, and the
// tools stay active for the arcs that follow. Activation is additive and
// idempotent: the fold keeps a set of names, so a repeat activation of a name
// already active changes nothing.
func (h *History) applyActivateDeferredTools(ev *events.Event, state *FoldState) error {
	pl, ok := ev.Payload.(events.ActivateDeferredToolsPayload)
	if !ok {
		return errors.New("expected payload type to be ActivateDeferredToolsPayload")
	}
	if ev.CorrelationID == nil {
		return fmt.Errorf("event %q of type %q has no correlation ID", ev.ID, ev.Typ)
	}
	arc, ok := state.arcs[*ev.CorrelationID]
	if !ok {
		return fmt.Errorf("no arc with ID=%s found for deferred tool activation", *ev.CorrelationID)
	}
	arc.Activations = append(arc.Activations, DeferredActivation{Seq: ev.Seq, ToolNames: pl.ToolNames})
	return nil
}

// applyDeactivateDeferredTools records a deferred-tool withdrawal on the arc,
// the inverse of applyActivateDeferredTools. The session's active set is derived
// from these records, never stored.
func (h *History) applyDeactivateDeferredTools(ev *events.Event, state *FoldState) error {
	pl, ok := ev.Payload.(events.DeactivateDeferredToolsPayload)
	if !ok {
		return errors.New("expected payload type to be DeactivateDeferredToolsPayload")
	}
	if ev.CorrelationID == nil {
		return fmt.Errorf("event %q of type %q has no correlation ID", ev.ID, ev.Typ)
	}
	arc, ok := state.arcs[*ev.CorrelationID]
	if !ok {
		return fmt.Errorf("no arc with ID=%s found for deferred tool deactivation", *ev.CorrelationID)
	}
	arc.Deactivations = append(arc.Deactivations, DeferredActivation{Seq: ev.Seq, ToolNames: pl.ToolNames})
	return nil
}
