package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

// This file holds what the two OpenAI encoders share: the role vocabulary,
// the tool-call ID mapping, the media resolution and the tool-list split.
// Each wire protocol has its own encoder next to its client — chatEncoder in
// openai_chat.go renders Chat Completions messages, responsesEncoder in
// openai_responses.go renders the Responses API's flat input items — and both
// build the SDK's parameter types directly, with no intermediate wire shape.

const (
	openAIRoleSystem    = "system"
	openAIRoleDeveloper = "developer"
	openAIRoleUser      = "user"
	openAIRoleAssistant = "assistant"
	openAIRoleTool      = "tool"
)

// vendorToolCallIDs indexes the provider identifiers a transcript carries, so
// the encoder can look one up by the log ID a tool result answers.
func vendorToolCallIDs(t *history.ModelTranscript) map[string]string {
	ids := map[string]string{}
	for _, message := range t.Messages {
		if assistant, ok := message.(history.ModelAssistantMessage); ok {
			for _, call := range assistant.ToolCalls {
				if call.VendorID != "" {
					ids[call.ID] = call.VendorID
				}
			}
		}
	}
	return ids
}

// openAIToolCallID returns the identifier a call travels under. A call the
// provider issued keeps the provider's own ID. A stand-in the projection
// synthesized never had one, so it gets an ID derived from its log ID.
func openAIToolCallID(vendorIDs map[string]string, logID string) string {
	if vendorID, ok := vendorIDs[logID]; ok && vendorID != "" {
		return vendorID
	}
	sum := sha256.Sum256([]byte(logID))
	return "call_" + hex.EncodeToString(sum[:])[:24]
}

// openAIHasSupportedMedia reports whether any part carries media the model's
// capabilities accept.
func openAIHasSupportedMedia(parts []events.ContentPart, caps Capabilities) bool {
	if !caps.SupportsMedia() {
		return false
	}
	for _, part := range parts {
		if part.Media != nil {
			return true
		}
	}
	return false
}

// openAIResolveMedia reads one media part's bytes through the run's store.
func openAIResolveMedia(ctx context.Context, media common.MediaStore, part events.ContentPart) ([]byte, string, error) {
	data, mime, err := media.Get(ctx, part.Media.Key)
	if err != nil {
		return nil, "", fmt.Errorf("resolve media %s: %w", part.Media.Key, err)
	}
	if mime == "" {
		mime = part.Media.Mime
	}
	return data, mime, nil
}

// openAIMediaPlaceholder is the text a media part degrades to where the wire
// has no part for it: no store, or a mime the API does not carry.
func openAIMediaPlaceholder(mime string, key string) string {
	return fmt.Sprintf("[%s %s]", mime, key)
}

// splitRequestTools splits the request's tool set the way the provider's
// prefix cache wants it: tools activated from the deferred set go to the
// additional list where the model's capabilities name a native
// additional-tools channel; otherwise they are appended to the top-level list,
// whose prefix then stays byte-identical across activations.
func splitRequestTools(set ToolSet, caps Capabilities) (topLevel, deferred []*mcp.Tool) {
	if set == nil {
		return nil, nil
	}
	topLevel, deferredActivated := SplitRequestTools(set.All())
	if caps.SupportsAdditionalTools() {
		return topLevel, deferredActivated
	}
	return append(topLevel, deferredActivated...), nil
}

// openAISchemaMap renders a tool's input schema as the parameters object both
// OpenAI wire protocols carry.
func openAISchemaMap(schema any) map[string]any {
	if m, ok := schema.(map[string]any); ok {
		return m
	}
	var out map[string]any
	raw, err := json.Marshal(schema)
	if err != nil {
		return map[string]any{}
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return map[string]any{}
	}
	return out
}
