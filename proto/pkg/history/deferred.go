package history

import (
	"errors"
	"fmt"

	"fillbrunn.ai/kube-agent/proto/pkg/events"
)

// applyActivateDeferredTools records that deferred tools were declared to the
// model on the arc the event correlates to. Activation is additive and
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
	if arc.ActivatedDeferredTools == nil {
		arc.ActivatedDeferredTools = map[string]bool{}
	}
	for _, name := range pl.ToolNames {
		arc.ActivatedDeferredTools[name] = true
	}
	return nil
}
