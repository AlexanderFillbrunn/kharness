package agent

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

// DeferredTools returns copies of the tools with every one marked deferred:
// the whole set is held back from the model's top-level list and reachable
// only through search_tools, without marking each tool at its source or each
// binding in the agent definition. The marker rides on the copies' metadata,
// so the original tools are not mutated.
func DeferredTools(tools []*Tool) []*Tool {
	marked := make([]*Tool, 0, len(tools))
	for _, tool := range tools {
		cp := *tool
		cp.Deferred = true
		marked = append(marked, &cp)
	}
	return marked
}

// searchToolsTool and removeToolsTool are the synthesized tools a deferred
// binding adds to the request: they activate and deactivate deferred tools.
// Both are offered only when deferred tools exist.
func searchToolsTool() *Tool {
	return &Tool{
		Name: events.SearchToolsToolName,
		Description: "Search the tools that are not currently available and activate the matching ones. " +
			"Activated tools are declared to the model from the next turn on.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"query": map[string]any{
					"type":        "string",
					"description": "What the tool you are looking for does, or part of its name.",
				},
			},
			"required": []string{"query"},
		},
		Annotations: common.ToolAnnotations{ReadOnlyHint: true},
	}
}

func removeToolsTool() *Tool {
	return &Tool{
		Name: events.RemoveToolsToolName,
		Description: "Deactivate tools that were activated earlier, so they are no longer offered to you. " +
			"Only activated deferred tools can be removed.",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"names": map[string]any{
					"type":        "array",
					"items":       map[string]any{"type": "string"},
					"description": "The names of the activated tools to remove.",
				},
			},
			"required": []string{"names"},
		},
		Annotations: common.ToolAnnotations{ReadOnlyHint: true},
	}
}

// deferredTools lists the deferred tools the agent's provider holds, in the
// provider's fixed order.
func (a AgentLoop) deferredTools() []*Tool {
	var deferred []*Tool
	for _, tool := range a.toolsOrNil() {
		if tool.Deferred {
			deferred = append(deferred, tool)
		}
	}
	return deferred
}

// requestTools builds the tool list one request offers the model: the
// non-deferred tools in their fixed order, then search_tools and
// remove_tools if any deferred tools exist, then the arc's activated
// deferred tools, sorted by name. The top-level prefix therefore never
// changes when tools activate; only the appended tail grows.
func (a AgentLoop) requestTools(state *agentState) []*Tool {
	var top []*Tool
	var deferred []*Tool
	for _, t := range a.toolsOrNil() {
		if t.Deferred {
			deferred = append(deferred, t)
		} else {
			top = append(top, t)
		}
	}
	for _, tool := range (taskToolSet{a.tasks}).All() {
		top = append(top, tool)
	}
	for _, tool := range (interruptToolSet{a.interruptSpecs}).All() {
		top = append(top, tool)
	}
	if len(deferred) == 0 {
		return top
	}
	top = append(top, searchToolsTool(), removeToolsTool())
	activated := state.history.ActiveDeferredTools()
	var active []*Tool
	for _, tool := range deferred {
		if activated[tool.Name] {
			active = append(active, tool)
		}
	}
	slices.SortFunc(active, func(x, y *Tool) int { return strings.Compare(x.Name, y.Name) })
	return append(top, active...)
}

// SplitRequestTools splits a request's tool list into the top-level tools and
// the deferred tools activated for the request: requestTools only puts
// activated deferred tools into the list, so the Deferred marker alone tells
// the two apart. Encoders for APIs with a native additional-tools channel
// send the second list there; encoders with a single tool array append it
// after the first, so the top-level prefix stays stable.
func SplitRequestTools(tools []*Tool) (topLevel, deferredActivated []*Tool) {
	for _, tool := range tools {
		if tool.Deferred {
			deferredActivated = append(deferredActivated, tool)
		} else {
			topLevel = append(topLevel, tool)
		}
	}
	return topLevel, deferredActivated
}

// searchDeferredTools runs a search_tools call: it matches the query against
// the deferred tools, records a DEFERRED_TOOLS_DELTA event for the activated
// matches on the arc, and settles the call with what was activated. The delta
// and the call's result go in one write, so a worker that dies between them
// leaves neither.
func (a AgentLoop) searchDeferredTools(ctx context.Context, call *history.ToolCall, args any, state *agentState) error {
	query, _ := stringArg(args, "query")
	matches := a.matchDeferredTools(query, state.history.ActiveDeferredTools())

	var evs []*events.Event
	if len(matches) > 0 {
		names := make([]string, 0, len(matches))
		for _, tool := range matches {
			names = append(names, tool.Name)
		}
		evs = append(evs, &events.Event{
			Typ:           events.DeferredToolsDeltaEventType,
			CorrelationID: &state.arc.ID,
			Payload:       events.DeferredToolsDeltaPayload{Activated: names},
		})
	}
	evs = append(evs, callResult(call, ToolOutcome{Result: searchResult(query, matches)}, state.arc.ID))
	_, err := a.persistAndFold(ctx, state, evs...)
	return err
}

// matchDeferredTools returns the deferred tools the query matches, sorted by
// name. A tool already activated on the arc does not match again. The match is
// a case-insensitive substring over the tool's name and description.
func (a AgentLoop) matchDeferredTools(query string, activated map[string]bool) []*Tool {
	query = strings.ToLower(strings.TrimSpace(query))
	var matches []*Tool
	for _, tool := range a.deferredTools() {
		if activated[tool.Name] {
			continue
		}
		if query == "" ||
			strings.Contains(strings.ToLower(tool.Name), query) ||
			strings.Contains(strings.ToLower(tool.Description), query) {
			matches = append(matches, tool)
		}
	}
	slices.SortFunc(matches, func(x, y *Tool) int { return strings.Compare(x.Name, y.Name) })
	return matches
}

func searchResult(query string, matches []*Tool) string {
	if len(matches) == 0 {
		return fmt.Sprintf("no deferred tool matches %q", query)
	}
	names := make([]string, 0, len(matches))
	for _, tool := range matches {
		names = append(names, tool.Name)
	}
	return fmt.Sprintf("activated deferred tools for %q: %s. They are available from the next turn on.", query, strings.Join(names, ", "))
}

// removeDeferredTools runs a remove_tools call: it withdraws the named tools
// from the session's activated set, recording a DEFERRED_TOOLS_DELTA event
// for the ones that were active, and settles the call with what was removed.
// The event and the call's result go in one write, like searchDeferredTools.
func (a AgentLoop) removeDeferredTools(ctx context.Context, call *history.ToolCall, args any, state *agentState) error {
	names := stringSliceArg(args, "names")
	activated := state.history.ActiveDeferredTools()
	var removed []string
	for _, name := range names {
		if activated[name] {
			removed = append(removed, name)
		}
	}
	slices.Sort(removed)

	var evs []*events.Event
	if len(removed) > 0 {
		evs = append(evs, &events.Event{
			Typ:           events.DeferredToolsDeltaEventType,
			CorrelationID: &state.arc.ID,
			Payload:       events.DeferredToolsDeltaPayload{Deactivated: removed},
		})
	}
	evs = append(evs, callResult(call, ToolOutcome{Result: removeResult(names, removed)}, state.arc.ID))
	_, err := a.persistAndFold(ctx, state, evs...)
	return err
}

func removeResult(requested, removed []string) string {
	if len(removed) == 0 {
		return fmt.Sprintf("none of %v is an activated deferred tool; nothing was removed", requested)
	}
	return fmt.Sprintf("deactivated deferred tools: %s. They are no longer offered from the next turn on.", strings.Join(removed, ", "))
}

// stringSliceArg reads one string-array argument out of a call's arguments,
// which the log holds as decoded JSON.
func stringSliceArg(args any, key string) []string {
	fields, ok := args.(map[string]any)
	if !ok {
		return nil
	}
	items, ok := fields[key].([]any)
	if !ok {
		return nil
	}
	values := make([]string, 0, len(items))
	for _, item := range items {
		if value, ok := item.(string); ok && value != "" {
			values = append(values, value)
		}
	}
	return values
}
