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
		if err := registry.RegisterTool(MarkDeferredTool(&mcp.Tool{Name: name, Description: "deferred " + name}, DeferredMetaBinding), nil); err != nil {
			t.Fatalf("register %s: %v", name, err)
		}
	}
	return AgentLoop{tools: registry}
}

func toolNamesOf(tools []*mcp.Tool) []string {
	names := make([]string, 0, len(tools))
	for _, tool := range tools {
		names = append(names, tool.Name)
	}
	return names
}

// providerOverSet adapts a marked ToolSet back to a ToolProvider, answering
// lookups and calls from the provider underneath.
type providerOverSet struct {
	ToolSet
	prov ToolProvider
}

func (p providerOverSet) Get(name string) (*mcp.Tool, bool) { return p.prov.Get(name) }

func (p providerOverSet) Invoke(ctx context.Context, name string, args any) (ToolOutcome, error) {
	return p.prov.Invoke(ctx, name, args)
}

// A request offers the ordinary tools plus search_tools and remove_tools when
// deferred tools exist, and only the ordinary tools when they do not.
// Activated deferred tools are appended after them, sorted, stamped activated;
// the top-level prefix is the same with and without activations.
func TestRequestToolsSplitsTopLevelFromActivatedDeferred(t *testing.T) {
	loop := deferredTestLoop(t, "scale", "restart_deployment")

	plain := &agentState{history: &history.History{}, arc: &history.Arc{ID: "arc-1"}}
	got := toolNamesOf(loop.requestTools(plain))
	want := []string{"read_file", "run_bash", events.SearchToolsToolName, events.RemoveToolsToolName}
	if len(got) != len(want) {
		t.Fatalf("tools without activations = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("tools without activations = %v, want %v", got, want)
		}
	}

	activated := &agentState{
		history: historyWithActivatedTools("restart_deployment", "scale"),
		arc:     &history.Arc{ID: "arc-1"},
	}
	got = toolNamesOf(loop.requestTools(activated))
	want = []string{"read_file", "run_bash", events.SearchToolsToolName, events.RemoveToolsToolName, "restart_deployment", "scale"}
	if len(got) != len(want) {
		t.Fatalf("tools with activations = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("tools with activations = %v, want %v", got, want)
		}
	}

	// The activated tools carry the activated marker; the top-level tools,
	// search_tools and remove_tools do not.
	tools := loop.requestTools(activated)
	for _, tool := range tools[4:] {
		if value, ok := tool.Meta[DeferredToolMetaKey].(string); !ok || value != DeferredMetaActivated {
			t.Errorf("tool %s marker = %v, want %q", tool.Name, tool.Meta[DeferredToolMetaKey], DeferredMetaActivated)
		}
	}
	for _, tool := range tools[:4] {
		if _, ok := tool.Meta[DeferredToolMetaKey]; ok {
			t.Errorf("top-level tool %s carries a deferred marker", tool.Name)
		}
	}

	// No deferred tools: neither search_tools nor remove_tools is offered.
	plainLoop := deferredTestLoop(t)
	if got := toolNamesOf(plainLoop.requestTools(plain)); len(got) != 2 {
		t.Errorf("tools with no deferred bindings = %v, want the two ordinary tools", got)
	}
}

// DeferredTools marks every tool of the wrapped set deferred, on copies: the
// wrapped set's own tools keep no marker.
func TestDeferredToolsStampsTheWholeSet(t *testing.T) {
	registry := NewToolRegistry()
	for _, name := range []string{"list_pods", "restart_deployment"} {
		if err := registry.RegisterTool(&mcp.Tool{Name: name}, nil); err != nil {
			t.Fatalf("register %s: %v", name, err)
		}
	}
	wrapped := DeferredTools(registry)
	for _, tool := range wrapped.All() {
		if !IsDeferredTool(tool) {
			t.Errorf("tool %s carries no deferred marker", tool.Name)
		}
	}
	for _, tool := range registry.All() {
		if IsDeferredTool(tool) {
			t.Errorf("the wrapped registry's own tool %s was mutated", tool.Name)
		}
	}

	// A nil set contributes nothing.
	if got := DeferredTools(nil).All(); len(got) != 0 {
		t.Errorf("DeferredTools(nil).All() = %v, want empty", toolNamesOf(got))
	}

	// Wrapping feeds requestTools: the whole set is deferred, so the request
	// offers search_tools and remove_tools but none of the wrapped tools until
	// activated. A provider over the marked set answers Get and Invoke from the
	// registry underneath.
	loop := AgentLoop{tools: providerOverSet{ToolSet: wrapped, prov: registry}}
	state := &agentState{history: &history.History{}, arc: &history.Arc{ID: "arc-1"}}
	got := toolNamesOf(loop.requestTools(state))
	want := []string{events.SearchToolsToolName, events.RemoveToolsToolName}
	if len(got) != len(want) {
		t.Fatalf("request tools = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("request tools = %v, want %v", got, want)
		}
	}
}

// SplitRequestTools separates the top-level list from the activated deferred
// list by the marker, and drops a deferred tool that was not activated.
func TestSplitRequestTools(t *testing.T) {
	tools := []*mcp.Tool{
		{Name: "read_file"},
		MarkDeferredTool(&mcp.Tool{Name: "list_pods"}, DeferredMetaBinding), // not activated: dropped
		MarkDeferredTool(&mcp.Tool{Name: "scale"}, DeferredMetaActivated),
		{Name: events.SearchToolsToolName},
	}
	top, deferred := SplitRequestTools(tools)
	if got := toolNamesOf(top); len(got) != 2 || got[0] != "read_file" || got[1] != events.SearchToolsToolName {
		t.Errorf("top level = %v, want [read_file search_tools]", got)
	}
	if got := toolNamesOf(deferred); len(got) != 1 || got[0] != "scale" {
		t.Errorf("deferred activated = %v, want [scale]", got)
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
		tools := loop.requestTools(state)
		if _, err := llm.Response(context.Background(), projectLast(t, userArcHistory(t)), &LLMOptions{Tools: toolList(tools)}); err != nil {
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
	want := []string{"read_file", "run_bash", events.SearchToolsToolName, events.RemoveToolsToolName}
	if !slices.Equal(got, want) {
		t.Errorf("wire tools without activations = %v, want %v", got, want)
	}

	activated := &agentState{
		history: historyWithActivatedTools("scale", "restart_deployment"),
		arc:     &history.Arc{ID: "arc-1"},
	}
	got = send(t, activated)
	want = []string{"read_file", "run_bash", events.SearchToolsToolName, events.RemoveToolsToolName, "restart_deployment", "scale"}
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
	want = []string{"read_file", "run_bash", events.SearchToolsToolName, events.RemoveToolsToolName, "scale"}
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
