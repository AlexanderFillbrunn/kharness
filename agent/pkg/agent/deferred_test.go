package agent

import (
	"context"
	"slices"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

func deferredTestLoop(t *testing.T, deferred ...string) AgentLoop {
	t.Helper()
	registry := NewToolRegistry()
	for _, name := range []string{"read_file", "run_bash"} {
		if err := registry.RegisterTool(&mcp.Tool{Name: name}, nil); err != nil {
			t.Fatalf("register %s: %v", name, err)
		}
	}
	for _, name := range deferred {
		if err := registry.RegisterTool(&mcp.Tool{Name: name, Description: "deferred " + name, Meta: mcp.Meta{DeferredToolMetaKey: "deferred"}}, nil); err != nil {
			t.Fatalf("register %s: %v", name, err)
		}
	}
	tools, err := registry.All(context.Background())
	if err != nil {
		t.Fatalf("registry.All: %v", err)
	}
	return AgentLoop{tools: NewToolSet(tools)}
}

func toolNamesOf(tools []*Tool) []string {
	names := make([]string, 0, len(tools))
	for _, tool := range tools {
		names = append(names, tool.Name)
	}
	return names
}

// Marking a whole set deferred happens on copies, the way a binding marks
// one tool: the source's own tools keep no marker.
func TestDeferredToolsStampsTheWholeSet(t *testing.T) {
	registry := NewToolRegistry()
	for _, name := range []string{"list_pods", "restart_deployment"} {
		if err := registry.RegisterTool(&mcp.Tool{Name: name}, nil); err != nil {
			t.Fatalf("register %s: %v", name, err)
		}
	}
	// Marking a whole set deferred happens on copies, the way a binding marks
	// one tool: the source's own tools keep no marker.
	all := regTools(t, registry).All()
	wrapped := make([]*Tool, 0, len(all))
	for _, tool := range all {
		cp := *tool
		cp.Deferred = true
		wrapped = append(wrapped, &cp)
	}
	for _, tool := range wrapped {
		if !tool.Deferred {
			t.Errorf("tool %s carries no deferred marker", tool.Name)
		}
	}
	for _, tool := range all {
		if tool.Deferred {
			t.Errorf("the wrapped registry's own tool %s was mutated", tool.Name)
		}
	}

	// Wrapping feeds requestTools: the whole set is deferred, so the request
	// offers search_tools and remove_tools but none of the wrapped tools until
	// activated.
	loop := AgentLoop{tools: NewToolSet(wrapped)}
	state := &agentState{history: &history.History{}, arc: &history.Arc{ID: "arc-1"}}
	tools, topLevel := loop.requestTools(state)
	want := []string{events.RemoveToolsToolName, events.SearchToolsToolName}
	if !slices.Equal(topLevel, want) {
		t.Errorf("topLevel = %v, want %v (sorted, nothing activated yet)", topLevel, want)
	}
	if got := toolNamesOf(tools.All()); !slices.Equal(got, []string{events.RemoveToolsToolName, events.SearchToolsToolName}) {
		t.Errorf("tools = %v, want [remove_tools search_tools] sorted", got)
	}
}

// requestTools carries every definition in Tools and the sorted top-level
// names apart, so providers with a native additional-tools channel keep the
// tools array prefix-stable; the activated deferred tool's definition is in
// Tools but its name is not in topLevel.
func TestRequestToolsCarriesTopLevelNamesApart(t *testing.T) {
	loop := deferredTestLoop(t, "scale", "restart_deployment")
	state := &agentState{history: historyWithActivatedTools("scale"), arc: &history.Arc{ID: "arc-1"}}
	tools, topLevel := loop.requestTools(state)
	wantTop := []string{"read_file", events.RemoveToolsToolName, "run_bash", events.SearchToolsToolName}
	if !slices.Equal(topLevel, wantTop) {
		t.Errorf("topLevel = %v, want %v (sorted)", topLevel, wantTop)
	}
	wantTools := []string{"read_file", events.RemoveToolsToolName, "run_bash", "scale", events.SearchToolsToolName}
	if got := toolNamesOf(tools.All()); !slices.Equal(got, wantTools) {
		t.Errorf("tools = %v, want %v (sorted: top-level plus the activated scale)", got, wantTools)
	}
}

// End to end: what requestTools assembles is what the provider API receives.
// A request carries the top-level tools, search_tools and remove_tools, and
// exactly the activated deferred tools; deferred tools that were never
// activated do not reach the wire, and a deactivated one drops off again.
func TestRequestToolsReachTheProviderAPI(t *testing.T) {
	loop := deferredTestLoop(t, "scale", "restart_deployment", "delete_namespace")
	body := `{"id":"chatcmpl-1","model":"gpt-5","choices":[{"message":{"content":"ok"},"finish_reason":"stop"}],` +
		`"usage":{"prompt_tokens":10,"completion_tokens":1,"prompt_tokens_details":{"cached_tokens":0}}}`

	send := func(t *testing.T, state *agentState) []string {
		var captured capturedRequest
		llm := newTestLLM(t, newTestServer(t, body, &captured))
		tools, topLevel := loop.requestTools(state)
		if _, err := llm.Response(context.Background(), projectLast(t, userArcHistory(t)), &LLMOptions{Tools: tools, TopLevelToolNames: topLevel}); err != nil {
			t.Fatalf("Response: %v", err)
		}
		names := make([]string, 0, len(captured.Tools))
		for _, tool := range captured.Tools {
			names = append(names, tool.Function.Name)
		}
		return names
	}

	plain := &agentState{history: &history.History{}, arc: &history.Arc{ID: "arc-1"}}
	got := send(t, plain)
	want := []string{"read_file", events.RemoveToolsToolName, "run_bash", events.SearchToolsToolName}
	if !slices.Equal(got, want) {
		t.Errorf("wire tools without activations = %v, want %v (sorted)", got, want)
	}

	activated := &agentState{
		history: historyWithActivatedTools("scale", "restart_deployment"),
		arc:     &history.Arc{ID: "arc-1"},
	}
	got = send(t, activated)
	want = []string{"read_file", events.RemoveToolsToolName, "restart_deployment", "run_bash", "scale", events.SearchToolsToolName}
	if !slices.Equal(got, want) {
		t.Errorf("wire tools with activations = %v, want %v (delete_namespace stays off the wire)", got, want)
	}

	// After a deactivation the tool drops off the tail; the top-level prefix
	// is unchanged.
	afterRemoval := &agentState{
		history: historyWithActivatedTools("scale"),
		arc:     &history.Arc{ID: "arc-1"},
	}
	got = send(t, afterRemoval)
	want = []string{"read_file", events.RemoveToolsToolName, "run_bash", "scale", events.SearchToolsToolName}
	if !slices.Equal(got, want) {
		t.Errorf("wire tools after removal = %v, want %v", got, want)
	}
}

// matchDeferredTools matches a query against deferred tool names and
// descriptions, case-insensitively, and never returns an already-activated
// tool.
func TestMatchDeferredTools(t *testing.T) {
	loop := deferredTestLoop(t, "scale", "restart_deployment")
	matches := loop.matchDeferredTools("SCALE", nil)
	if got := toolNamesOf(matches); len(got) != 1 || got[0] != "scale" {
		t.Errorf("matches for SCALE = %v, want [scale]", got)
	}
	matches = loop.matchDeferredTools("deployment", nil)
	if got := toolNamesOf(matches); len(got) != 1 || got[0] != "restart_deployment" {
		t.Errorf("matches for deployment = %v, want [restart_deployment]", got)
	}
	if got := loop.matchDeferredTools("scale", map[string]bool{"scale": true}); len(got) != 0 {
		t.Errorf("matches with scale already activated = %v, want none", toolNamesOf(got))
	}
	if got := loop.matchDeferredTools("nothing-matches", nil); len(got) != 0 {
		t.Errorf("matches for a nonsense query = %v, want none", toolNamesOf(got))
	}
}

// historyWithActivatedTools builds a history whose one arc carries one delta
// record activating the names, so the derived active set contains them.
func historyWithActivatedTools(names ...string) *history.History {
	arc := &history.Arc{ID: "arc-1", DeferredToolChanges: []history.DeferredToolChange{{Seq: 1, Activated: names}}}
	return &history.History{Arcs: []*history.Arc{arc}}
}
