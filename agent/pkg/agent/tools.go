package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
)

// Tool is one callable tool: the wire metadata the model is offered, and how a
// call to it runs. The metadata is the *mcp.Tool the SDKs send; Invoke is only
// needed in this process, at the call site.
type Tool struct {
	Metadata *mcp.Tool
	Invoke   func(ctx context.Context, args any) (ToolOutcome, error)
}

// ToolRegistry is one in-process source of tools: each registered tool is a
// Tool carrying its metadata and its handler as Invoke. It answers as a
// single-source ToolResolver — the source argument is the key it is registered
// under in a MapToolResolvers, and is ignored here.
type ToolRegistry struct {
	tools map[string]*Tool
}

// NewToolRegistry returns an empty registry ready to take tools.
func NewToolRegistry() *ToolRegistry {
	return &ToolRegistry{tools: map[string]*Tool{}}
}

func (r *ToolRegistry) RegisterTool(tool *mcp.Tool, handler mcp.ToolHandler) error {
	_, nok := r.tools[tool.Name]
	if nok {
		return fmt.Errorf("a tool with name %s has already been registered", tool.Name)
	}

	r.tools[tool.Name] = &Tool{Metadata: tool, Invoke: invokeHandler(tool.Name, handler)}

	return nil
}

// Get returns one registered tool by name.
func (r *ToolRegistry) Get(name string) (*Tool, bool) {
	t, ok := r.tools[name]
	return t, ok
}

// All returns every registered tool, ordered by name so that two requests
// built from the same registry carry the same prefix.
func (r *ToolRegistry) All(ctx context.Context) ([]*Tool, error) {
	names := make([]string, 0, len(r.tools))
	for name := range r.tools {
		names = append(names, name)
	}
	slices.Sort(names)

	tools := make([]*Tool, 0, len(names))
	for _, name := range names {
		tools = append(tools, r.tools[name])
	}
	return tools, nil
}

// Resolve implements ToolResolver for this registry as a single source: the
// source argument is ignored, the map dispatches on it.
func (r *ToolRegistry) Resolve(ctx context.Context, _, name string) (*Tool, error) {
	t, ok := r.tools[name]
	if !ok {
		return nil, fmt.Errorf("tool not registered: %s", name)
	}
	return t, nil
}

// ResolveFrom implements ToolResolver: this registry is one source, so it
// returns all of its tools whatever the source argument.
func (r *ToolRegistry) ResolveFrom(ctx context.Context, _ string) ([]*Tool, error) {
	return r.All(ctx)
}

// SafeToRepeat reports whether running a tool twice with the same arguments
// is as good as running it once. It answers from the tool's own annotations,
// so a tool that declares neither hint is not safe to repeat.
func SafeToRepeat(tool *mcp.Tool) bool {
	if tool == nil || tool.Annotations == nil {
		return false
	}
	return tool.Annotations.ReadOnlyHint || tool.Annotations.IdempotentHint
}

// ReadOnly reports whether a tool declares that it only reads, so calls to it
// may run beside each other. It answers from the tool's own annotations, so a
// tool that declares no hint is not read-only.
//
// This is deliberately narrower than SafeToRepeat: an idempotent call may
// still mutate, and two of those racing is what parallel waves exist to
// prevent. See docs/PARALLEL-TOOLS.md.
func ReadOnly(tool *mcp.Tool) bool {
	if tool == nil || tool.Annotations == nil {
		return false
	}
	return tool.Annotations.ReadOnlyHint
}

// ToolOutcome is what a tool produced, in the terms the log records it in.
type ToolOutcome struct {
	Result  any
	IsError bool
}

// invokeHandler wraps an mcp.ToolHandler as a Tool's Invoke: the log holds
// arguments as decoded JSON and a handler takes them raw.
//
// The returned error means the call could not be made or the tool broke. A
// tool reporting its own failure returns an outcome with IsError set instead,
// which is the distinction MCP draws.
//
// A panic is not recovered. It takes the worker with it and leaves the call
// dispatched with no result, which is what the log says about work nobody can
// account for.
func invokeHandler(name string, handler mcp.ToolHandler) func(ctx context.Context, args any) (ToolOutcome, error) {
	return func(ctx context.Context, args any) (ToolOutcome, error) {
		raw, err := json.Marshal(args)
		if err != nil {
			return ToolOutcome{}, fmt.Errorf("marshal arguments for %s: %w", name, err)
		}

		// These tools run in this process, so the request carries no session.
		result, err := handler(ctx, &mcp.CallToolRequest{
			Params: &mcp.CallToolParamsRaw{Name: name, Arguments: raw},
		})
		if err != nil {
			return ToolOutcome{}, fmt.Errorf("call %s: %w", name, err)
		}
		if result == nil {
			return ToolOutcome{}, fmt.Errorf("tool %s returned no result", name)
		}
		return ToolOutcome{Result: resultValue(result), IsError: result.IsError}, nil
	}
}

// offloadToolMedia turns a tool outcome whose result carries media content
// (an image, an audio sample) into a structured events.ToolResult: the media
// bytes go into the run's session-scoped store and the log keeps references.
// An outcome without media content is returned unchanged. A nil store is an
// error where media is present, never a silent inline of the bytes.
func offloadToolMedia(ctx context.Context, sessionMedia common.MediaStore, outcome ToolOutcome) (ToolOutcome, error) {
	content, ok := outcome.Result.([]mcp.Content)
	if !ok {
		return outcome, nil
	}
	result := events.ToolResult{}
	for _, item := range content {
		switch typed := item.(type) {
		case *mcp.TextContent:
			if result.Text != "" {
				result.Text += "\n"
			}
			result.Text += typed.Text
		case *mcp.ImageContent:
			if sessionMedia == nil {
				return ToolOutcome{}, fmt.Errorf("tool result carries an image but the run has no media store")
			}
			key, err := sessionMedia.Put(ctx, typed.Data, typed.MIMEType)
			if err != nil {
				return ToolOutcome{}, fmt.Errorf("store tool result image: %w", err)
			}
			result.Parts = append(result.Parts, events.ContentPart{Media: mediaRef(key, typed.MIMEType, typed.Data)})
		case *mcp.AudioContent:
			if sessionMedia == nil {
				return ToolOutcome{}, fmt.Errorf("tool result carries audio but the run has no media store")
			}
			key, err := sessionMedia.Put(ctx, typed.Data, typed.MIMEType)
			if err != nil {
				return ToolOutcome{}, fmt.Errorf("store tool result audio: %w", err)
			}
			result.Parts = append(result.Parts, events.ContentPart{Media: mediaRef(key, typed.MIMEType, typed.Data)})
		}
	}
	outcome.Result = result
	return outcome, nil
}

// mediaRef builds the log's reference to stored media bytes.
func mediaRef(key, mime string, raw []byte) *events.MediaRef {
	sum := sha256.Sum256(raw)
	return &events.MediaRef{
		Key:    key,
		Mime:   mime,
		Size:   int64(len(raw)),
		SHA256: hex.EncodeToString(sum[:]),
	}
}

// resultValue reduces a tool result to the one value the log keeps, preferring
// structured output where a tool produced it.
func resultValue(result *mcp.CallToolResult) any {
	if result.StructuredContent != nil {
		return result.StructuredContent
	}

	var text []string
	for _, content := range result.Content {
		if textual, ok := content.(*mcp.TextContent); ok {
			text = append(text, textual.Text)
		}
	}
	if len(text) > 0 {
		return strings.Join(text, "\n")
	}
	if len(result.Content) > 0 {
		// Non-text content is kept as it came.
		return result.Content
	}
	return nil
}
