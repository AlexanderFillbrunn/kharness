package agent

import (
	"context"
	"encoding/base64"
	"fmt"
	"strings"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

// This file is the Anthropic half of the encoding step ENCODING.md specifies:
// it turns a ModelTranscript into the system string and the messages of a
// Messages API request. Unlike OpenAI, Anthropic takes the system prompt as a
// top-level parameter and rejects adjacent same-role messages, so instruction
// messages are folded into the system string and consecutive same-role
// messages are merged.

const (
	anthropicRoleUser      = "user"
	anthropicRoleAssistant = "assistant"
)

// anthropicMessage is one entry of the request's `messages` array. Content is
// a string for a plain message, or []anthropicBlock where the message carries
// tool calls, tool results or media.
type anthropicMessage struct {
	Role    string `json:"role"`
	Content any    `json:"content"`
}

// anthropicBlock is one content block: text, tool_use, tool_result, image.
type anthropicBlock struct {
	Type      string             `json:"type"`
	Text      string             `json:"text,omitempty"`
	ID        string             `json:"id,omitempty"`
	Name      string             `json:"name,omitempty"`
	Input     any                `json:"input,omitempty"`
	ToolUseID string             `json:"tool_use_id,omitempty"`
	Content   any                `json:"content,omitempty"`
	IsError   bool               `json:"is_error,omitempty"`
	Source    *anthropicSource   `json:"source,omitempty"`
}

type anthropicSource struct {
	Type      string `json:"type"` // "base64"
	MediaType string `json:"media_type"`
	Data      string `json:"data"`
}

type anthropicTool struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	InputSchema any    `json:"input_schema"`
}

// anthropicEncoder holds the per-request state of one Anthropic encoding.
type anthropicEncoder struct {
	vendorIDs map[string]string
	media     common.MediaStore
	caps      Capabilities
}

// encodeTranscript renders a transcript as the system string and the messages
// of one Messages API request, merging adjacent same-role messages as the API
// requires.
func (e anthropicEncoder) encodeTranscript(ctx context.Context, transcript *history.ModelTranscript, systemPrompt string) (string, []anthropicMessage, error) {
	var system []string
	if systemPrompt != "" {
		system = append(system, systemPrompt)
	}

	messages := make([]anthropicMessage, 0, len(transcript.Messages))
	for _, message := range transcript.Messages {
		if text, ok := message.(history.ModelTextMessage); ok && text.MessageRole == history.ModelRoleInstruction {
			system = append(system, events.PartsText(text.Parts))
			continue
		}
		encoded, err := e.encodeMessage(ctx, message)
		if err != nil {
			return "", nil, err
		}
		messages = appendAnthropic(messages, encoded)
	}
	return strings.Join(system, "\n\n"), messages, nil
}

// appendAnthropic appends messages, merging into the last one where the role
// repeats, which the Messages API rejects.
func appendAnthropic(messages []anthropicMessage, encoded []anthropicMessage) []anthropicMessage {
	for _, m := range encoded {
		if n := len(messages); n > 0 && messages[n-1].Role == m.Role {
			messages[n-1].Content = mergeAnthropicContent(messages[n-1].Content, m.Content)
			continue
		}
		messages = append(messages, m)
	}
	return messages
}

// mergeAnthropicContent concatenates two contents of the same role, as strings
// where both are plain and as blocks where either is a block list.
func mergeAnthropicContent(a, b any) any {
	as, aIsString := a.(string)
	bs, bIsString := b.(string)
	if aIsString && bIsString {
		if as == "" {
			return bs
		}
		if bs == "" {
			return as
		}
		return as + "\n\n" + bs
	}
	blocks := toAnthropicBlocks(a)
	blocks = append(blocks, toAnthropicBlocks(b)...)
	return blocks
}

func toAnthropicBlocks(content any) []anthropicBlock {
	switch c := content.(type) {
	case string:
		if c == "" {
			return nil
		}
		return []anthropicBlock{{Type: "text", Text: c}}
	case []anthropicBlock:
		return c
	}
	return nil
}

// encodeMessage renders one transcript message. A tool result becomes a user
// message carrying a tool_result block; an assistant message carries text and
// tool_use blocks.
func (e anthropicEncoder) encodeMessage(ctx context.Context, message history.ModelMessage) ([]anthropicMessage, error) {
	switch m := message.(type) {
	case history.ModelTextMessage:
		role := anthropicRoleUser
		content, err := e.encodeParts(ctx, m.Parts)
		if err != nil {
			return nil, err
		}
		return []anthropicMessage{{Role: role, Content: content}}, nil

	case history.ModelNoteMessage:
		return []anthropicMessage{{Role: anthropicRoleUser, Content: m.Content}}, nil

	case history.ModelAssistantMessage:
		return e.encodeAssistant(m), nil

	case history.ModelToolMessage:
		text := events.PartsText(m.Parts)
		content := any(text)
		if e.caps.SupportsMedia() {
			content = e.encodeToolResultParts(ctx, m.Parts)
		}
		return []anthropicMessage{{Role: anthropicRoleUser, Content: []anthropicBlock{{
			Type:      "tool_result",
			ToolUseID: e.toolCallID(m.ToolCallID),
			Content:   content,
			IsError:   m.IsError,
		}}}}, nil
	}
	return nil, fmt.Errorf("cannot encode model message of type %T", message)
}

// encodeParts renders content as a plain string, or as blocks where the
// message carries media the model supports.
func (e anthropicEncoder) encodeParts(ctx context.Context, parts []events.ContentPart) (any, error) {
	if !e.hasSupportedMedia(parts) {
		return events.PartsText(parts), nil
	}
	blocks := make([]anthropicBlock, 0, len(parts))
	for _, part := range parts {
		if part.Media == nil {
			blocks = append(blocks, anthropicBlock{Type: "text", Text: part.Text})
			continue
		}
		if e.media == nil {
			blocks = append(blocks, anthropicBlock{Type: "text", Text: fmt.Sprintf("[%s %s]", part.Media.Mime, part.Media.Key)})
			continue
		}
		data, mime, err := e.media.Get(ctx, part.Media.Key)
		if err != nil {
			return nil, fmt.Errorf("resolve media %s: %w", part.Media.Key, err)
		}
		if mime == "" {
			mime = part.Media.Mime
		}
		if strings.HasPrefix(mime, "image/") {
			blocks = append(blocks, anthropicBlock{
				Type:   "image",
				Source: &anthropicSource{Type: "base64", MediaType: mime, Data: base64.StdEncoding.EncodeToString(data)},
			})
		} else {
			blocks = append(blocks, anthropicBlock{Type: "text", Text: fmt.Sprintf("[%s %s]", mime, part.Media.Key)})
		}
	}
	return blocks, nil
}

func (e anthropicEncoder) encodeToolResultParts(ctx context.Context, parts []events.ContentPart) any {
	content, err := e.encodeParts(ctx, parts)
	if err != nil {
		return events.PartsText(parts)
	}
	if blocks, ok := content.([]anthropicBlock); ok {
		return blocks
	}
	return content
}

func (e anthropicEncoder) hasSupportedMedia(parts []events.ContentPart) bool {
	if !e.caps.SupportsMedia() {
		return false
	}
	for _, part := range parts {
		if part.Media != nil {
			return true
		}
	}
	return false
}

func (e anthropicEncoder) encodeAssistant(message history.ModelAssistantMessage) []anthropicMessage {
	var blocks []anthropicBlock
	if message.Content != "" {
		blocks = append(blocks, anthropicBlock{Type: "text", Text: message.Content})
	}
	for _, call := range message.ToolCalls {
		blocks = append(blocks, anthropicBlock{
			Type:  "tool_use",
			ID:    e.toolCallID(call.ID),
			Name:  call.Name,
			Input: call.Args,
		})
	}
	if blocks == nil {
		return []anthropicMessage{{Role: anthropicRoleAssistant, Content: ""}}
	}
	return []anthropicMessage{{Role: anthropicRoleAssistant, Content: blocks}}
}

func (e anthropicEncoder) toolCallID(logID string) string {
	if vendorID, ok := e.vendorIDs[logID]; ok && vendorID != "" {
		return vendorID
	}
	return anthropicCallID(logID)
}

// encodeAnthropicTools renders the tool set as the request's tools array.
// Anthropic has no separate channel for activated deferred tools, so they are
// appended to the one list.
func encodeAnthropicTools(set ToolSet) []anthropicTool {
	if set == nil {
		return nil
	}
	all := set.All()
	encoded := make([]anthropicTool, 0, len(all))
	for _, tool := range all {
		encoded = append(encoded, anthropicTool{
			Name:        tool.Name,
			Description: tool.Description,
			InputSchema: tool.InputSchema,
		})
	}
	return encoded
}
