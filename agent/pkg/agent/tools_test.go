package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// registryWith returns a registry holding one tool under the given handler.
// mcpTools returns a registry's tools' metadata, as the wire takes it.
func mcpTools(t *testing.T, r *ToolRegistry) []*mcp.Tool {
	t.Helper()
	tools := regTools(t, r).All()
	out := make([]*mcp.Tool, 0, len(tools))
	for _, tool := range tools {
		out = append(out, mcpToolFor(tool.Metadata))
	}
	return out
}

// invokeReg invokes one tool of a registry by name, as the loop does.
func invokeReg(t *testing.T, r *ToolRegistry, name string, args any) (ToolOutcome, error) {
	t.Helper()
	tool, ok := r.Get(name)
	if !ok {
		return ToolOutcome{}, fmt.Errorf("tool not registered: %s", name)
	}
	return tool.Invoke(context.Background(), args)
}

// regTools returns a registry's tools as the slice NewAgentLoop takes.
func regTools(t *testing.T, r *ToolRegistry) ToolSet {
	t.Helper()
	tools, err := r.All(context.Background())
	if err != nil {
		t.Fatalf("registry.All: %v", err)
	}
	return NewToolSet(tools)
}

func registryWith(t *testing.T, name string, handler mcp.ToolHandler) *ToolRegistry {
	t.Helper()
	registry := NewToolRegistry()
	if err := registry.RegisterTool(&mcp.Tool{Name: name}, handler); err != nil {
		t.Fatalf("register: %v", err)
	}
	return registry
}

func TestInvokePassesArgumentsAndReturnsText(t *testing.T) {
	var got json.RawMessage
	registry := registryWith(t, "list_pods", func(_ context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		got = req.Params.Arguments
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "2 pending"}}}, nil
	})

	outcome, err := invokeReg(t, registry, "list_pods", map[string]any{"namespace": "kube-system"})
	if err != nil {
		t.Fatalf("Invoke: %v", err)
	}
	if string(got) != `{"namespace":"kube-system"}` {
		t.Errorf("handler saw arguments %s", got)
	}
	if outcome.Result != "2 pending" || outcome.IsError {
		t.Errorf("outcome = %+v, want the text result and no error", outcome)
	}
}

// Structured output survives as data rather than being flattened into prose.
func TestInvokePrefersStructuredContent(t *testing.T) {
	registry := registryWith(t, "count", func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{
			Content:           []mcp.Content{&mcp.TextContent{Text: "2"}},
			StructuredContent: map[string]any{"pending": 2},
		}, nil
	})

	outcome, err := invokeReg(t, registry, "count", nil)
	if err != nil {
		t.Fatalf("Invoke: %v", err)
	}
	structured, ok := outcome.Result.(map[string]any)
	if !ok || structured["pending"] != 2 {
		t.Errorf("result = %#v, want the structured content", outcome.Result)
	}
}

// A tool reporting its own failure is an outcome, not an error: the model can
// correct it.
func TestInvokeReportsToolFailureAsOutcome(t *testing.T) {
	registry := registryWith(t, "restart", func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return &mcp.CallToolResult{
			IsError: true,
			Content: []mcp.Content{&mcp.TextContent{Text: "no such deployment"}},
		}, nil
	})

	outcome, err := invokeReg(t, registry, "restart", nil)
	if err != nil {
		t.Fatalf("Invoke: %v", err)
	}
	if !outcome.IsError || outcome.Result != "no such deployment" {
		t.Errorf("outcome = %+v, want a failure the model is told about", outcome)
	}
}

func TestInvokeErrorsOnBrokenAndUnknownTools(t *testing.T) {
	registry := registryWith(t, "broken", func(context.Context, *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		return nil, errors.New("connection refused")
	})

	if _, err := invokeReg(t, registry, "broken", nil); err == nil {
		t.Error("a handler that failed returned no error")
	}
	if _, err := invokeReg(t, registry, "absent", nil); err == nil {
		t.Error("an unregistered tool returned no error")
	}
}
