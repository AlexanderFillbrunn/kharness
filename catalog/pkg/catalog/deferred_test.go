package catalog

import (
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
)

// A binding marked deferred is offered by the selected set with the deferred
// marker on a copy, so the source's own tool is not mutated.
func TestSelectToolsMarksDeferredBindings(t *testing.T) {
	source := agent.NewToolRegistry()
	if err := source.RegisterTool(&mcp.Tool{Name: "list_pods"}, nil); err != nil {
		t.Fatalf("register: %v", err)
	}
	if err := source.RegisterTool(&mcp.Tool{Name: "restart_deployment"}, nil); err != nil {
		t.Fatalf("register: %v", err)
	}

	selected, err := SelectTools([]ToolBinding{
		{Source: "src", Name: "list_pods"},
		{Source: "src", Name: "restart_deployment", Deferred: true},
	}, map[string]agent.ToolProvider{"src": source})
	if err != nil {
		t.Fatalf("SelectTools: %v", err)
	}

	tools := selected.All()
	if len(tools) != 2 {
		t.Fatalf("offered %d tools, want 2", len(tools))
	}
	if agent.IsDeferredTool(tools[0]) {
		t.Errorf("list_pods carries a deferred marker, want none")
	}
	if !agent.IsDeferredTool(tools[1]) {
		t.Fatalf("restart_deployment carries no deferred marker")
	}
	if value := tools[1].Meta[agent.DeferredToolMetaKey]; value != agent.DeferredMetaBinding {
		t.Errorf("marker = %v, want %q", value, agent.DeferredMetaBinding)
	}

	// The source's tool is unchanged: the marker lives on the copy.
	original, _ := source.Get("restart_deployment")
	if agent.IsDeferredTool(original) {
		t.Error("the source's own tool was mutated with the deferred marker")
	}
}
