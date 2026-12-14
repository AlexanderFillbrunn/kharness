package catalog

import (
	"context"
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

	selected, err := SelectTools(context.Background(), []ToolBinding{
		{Source: "src", Name: "list_pods"},
		{Source: "src", Name: "restart_deployment", Deferred: true},
	}, agent.MapToolResolvers{"src": source})
	if err != nil {
		t.Fatalf("SelectTools: %v", err)
	}

	all := selected.All()
	if len(all) != 2 {
		t.Fatalf("offered %d tools, want 2", len(all))
	}
	if agent.IsDeferredTool(all[0].Metadata) {
		t.Errorf("list_pods carries a deferred marker, want none")
	}
	if !agent.IsDeferredTool(all[1].Metadata) {
		t.Fatalf("restart_deployment carries no deferred marker")
	}
	if value := all[1].Metadata.Meta[agent.DeferredToolMetaKey]; value != agent.DeferredMetaBinding {
		t.Errorf("marker = %v, want %q", value, agent.DeferredMetaBinding)
	}

	// The source's tool is unchanged: the marker lives on the copy.
	original, _ := source.Get("restart_deployment")
	if agent.IsDeferredTool(original.Metadata) {
		t.Error("the source's own tool was mutated with the deferred marker")
	}
}
