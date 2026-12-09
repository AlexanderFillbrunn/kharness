package agent

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

// DeferredToolMetaKey is the mcp.Tool _meta key that marks a tool as deferred.
// A tool source stamps it with deferredMetaBinding when the agent definition
// binds the tool as deferred; the agent stamps the copy it offers the model
// with deferredMetaActivated once an ACTIVATE_DEFERRED_TOOLS record has
// activated the tool on the arc. The marker never reaches the model: encoders
// read only name, description and schema.
const DeferredToolMetaKey = "kharness/deferred"

const (
	// DeferredMetaBinding marks a tool that is deferred at binding time: held
	// back from the model until activated.
	DeferredMetaBinding = "deferred"
	// DeferredMetaActivated marks a deferred tool that this request declares
	// to the model because the arc's fold says it was activated.
	DeferredMetaActivated = "activated"
)

// IsDeferredTool reports whether the tool carries the deferred marker, whatever
// its value.
func IsDeferredTool(tool *mcp.Tool) bool {
	_, ok := deferredMetaValue(tool)
	return ok
}

func deferredMetaValue(tool *mcp.Tool) (string, bool) {
	if tool == nil {
		return "", false
	}
	value, ok := tool.Meta[DeferredToolMetaKey].(string)
	return value, ok
}

// MarkDeferredTool returns a copy of the tool carrying the deferred marker with
// the given value. The source's tool is never mutated, since it is shared by
// every agent that binds it.
func MarkDeferredTool(tool *mcp.Tool, value string) *mcp.Tool {
	marked := *tool
	meta := make(mcp.Meta, len(tool.Meta)+1)
	for k, v := range tool.Meta {
		meta[k] = v
	}
	meta[DeferredToolMetaKey] = value
	marked.Meta = meta
	return &marked
}

// searchToolsTool is the one synthesized tool a deferred binding adds to the
// request: it searches the deferred tools and activates the matches.
func searchToolsTool() *mcp.Tool {
	return &mcp.Tool{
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
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}
}

// deferredTools lists the deferred tools the agent's provider holds, in the
// provider's fixed order.
func (a AgentLoop) deferredTools() []*mcp.Tool {
	var deferred []*mcp.Tool
	for _, tool := range a.tools.All() {
		if IsDeferredTool(tool) {
			deferred = append(deferred, tool)
		}
	}
	return deferred
}

// requestTools builds the tool list one request offers the model: the
// non-deferred tools in their fixed order, then search_tools if any deferred
// tools exist, then the arc's activated deferred tools, sorted by name and
// stamped activated. The top-level prefix therefore never changes when tools
// activate; only the appended tail grows.
func (a AgentLoop) requestTools(state *agentState) []*mcp.Tool {
	all := CombineTools(a.tools, taskToolSet{a.tasks}, interruptToolSet{a.interruptSpecs}).All()
	var top []*mcp.Tool
	var deferred []*mcp.Tool
	for _, tool := range all {
		if IsDeferredTool(tool) {
			deferred = append(deferred, tool)
		} else {
			top = append(top, tool)
		}
	}
	if len(deferred) == 0 {
		return top
	}
	top = append(top, searchToolsTool())
	activated := state.history.ActivatedDeferredTools
	var active []*mcp.Tool
	for _, tool := range deferred {
		if activated[tool.Name] {
			active = append(active, MarkDeferredTool(tool, DeferredMetaActivated))
		}
	}
	slices.SortFunc(active, func(x, y *mcp.Tool) int { return strings.Compare(x.Name, y.Name) })
	return append(top, active...)
}

// SplitRequestTools splits a request's tool list into the top-level tools and
// the deferred tools activated for the request, by the deferred marker.
// Encoders for APIs with a native additional-tools channel send the second
// list there; encoders with a single tool array append it after the first, so
// the top-level prefix stays stable.
func SplitRequestTools(tools []*mcp.Tool) (topLevel, deferredActivated []*mcp.Tool) {
	for _, tool := range tools {
		if value, ok := deferredMetaValue(tool); ok && value == DeferredMetaActivated {
			deferredActivated = append(deferredActivated, tool)
		} else if ok {
			// A binding-level deferred marker that was not activated must not
			// reach the model at all; requestTools already filters those out,
			// so one here is dropped rather than sent.
			continue
		} else {
			topLevel = append(topLevel, tool)
		}
	}
	return topLevel, deferredActivated
}

// searchDeferredTools runs a search_tools call: it matches the query against
// the deferred tools, records an ACTIVATE_DEFERRED_TOOLS event for the matches
// on the arc, and settles the call with what was activated. The activation and
// the call's result go in one write, so a worker that dies between them leaves
// neither.
func (a AgentLoop) searchDeferredTools(ctx context.Context, call *history.ToolCall, args any, state *agentState) error {
	query, _ := stringArg(args, "query")
	matches := a.matchDeferredTools(query, state.history.ActivatedDeferredTools)

	var evs []*events.Event
	if len(matches) > 0 {
		names := make([]string, 0, len(matches))
		for _, tool := range matches {
			names = append(names, tool.Name)
		}
		evs = append(evs, &events.Event{
			Typ:           events.ActivateDeferredToolsEventType,
			CorrelationID: &state.arc.ID,
			Payload:       events.ActivateDeferredToolsPayload{ToolNames: names},
		})
	}
	evs = append(evs, callResult(call, ToolOutcome{Result: searchResult(query, matches)}, state.arc.ID))
	_, err := a.persistAndFold(ctx, state, evs...)
	return err
}

// matchDeferredTools returns the deferred tools the query matches, sorted by
// name. A tool already activated on the arc does not match again. The match is
// a case-insensitive substring over the tool's name and description.
func (a AgentLoop) matchDeferredTools(query string, activated map[string]bool) []*mcp.Tool {
	query = strings.ToLower(strings.TrimSpace(query))
	var matches []*mcp.Tool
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
	slices.SortFunc(matches, func(x, y *mcp.Tool) int { return strings.Compare(x.Name, y.Name) })
	return matches
}

func searchResult(query string, matches []*mcp.Tool) string {
	if len(matches) == 0 {
		return fmt.Sprintf("no deferred tool matches %q", query)
	}
	names := make([]string, 0, len(matches))
	for _, tool := range matches {
		names = append(names, tool.Name)
	}
	return fmt.Sprintf("activated deferred tools for %q: %s. They are available from the next turn on.", query, strings.Join(names, ", "))
}
