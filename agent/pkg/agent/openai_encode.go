package agent

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

// This file is the OpenAI half of the encoding step ENCODING.md specifies: it
// turns a ModelTranscript into the messages and tools of a Chat Completions
// request. It decides how the transcript is carried, never what the model is
// told.
//
// Three of the four repairs ENCODING.md lists are unreachable here, since
// OpenAI accepts adjacent same-role messages and constrains neither the first
// nor the last role. Merging is not done: it needs the actor behind each user
// message, which a ModelTextMessage does not carry.

const (
	openAIRoleSystem    = "system"
	openAIRoleDeveloper = "developer"
	openAIRoleUser      = "user"
	openAIRoleAssistant = "assistant"
	openAIRoleTool      = "tool"
)

// openAIMessage is one entry of the request's `messages` array. Content is a
// string for a plain message, or a []openAIContentPart where the message
// carries media; nil because an assistant message that only requests calls
// has no content at all, which is not the empty string.
type openAIMessage struct {
	Role       string           `json:"role"`
	Content    any              `json:"content,omitempty"`
	ToolCalls  []openAIToolCall `json:"tool_calls,omitempty"`
	ToolCallID string           `json:"tool_call_id,omitempty"`
}

// openAIContentPart is one entry of a multimodal content array.
type openAIContentPart struct {
	Type       string            `json:"type"`
	Text       string            `json:"text,omitempty"`
	ImageURL   *openAIImageURL   `json:"image_url,omitempty"`
	InputAudio *openAIInputAudio `json:"input_audio,omitempty"`
}

type openAIImageURL struct {
	URL string `json:"url"`
}

type openAIInputAudio struct {
	Data   string `json:"data"` // base64
	Format string `json:"format"`
}

type openAIToolCall struct {
	ID       string             `json:"id"`
	Type     string             `json:"type"`
	Function openAIFunctionCall `json:"function"`
}

// openAIFunctionCall carries the arguments as a JSON string, which is the
// shape OpenAI both emits and expects back.
type openAIFunctionCall struct {
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

type openAITool struct {
	Type     string         `json:"type"`
	Function openAIFunction `json:"function"`
}

type openAIFunction struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	Parameters  any    `json:"parameters,omitempty"`
}

// encoder holds the per-request state of one encoding.
type encoder struct {
	// vendorIDs maps a tool call's log ID to the identifier the provider
	// issued for it.
	vendorIDs map[string]string

	// media resolves media references in content parts to bytes, as data
	// URLs. It is the run's session-scoped store. Nil means media parts are
	// rendered as text placeholders, which is what a summarizer wants; the
	// run path always supplies a store.
	media common.MediaStore

	// caps is the effective capabilities of the model being encoded. A model
	// without media support gets every media part as a text placeholder, not
	// a content part.
	caps Capabilities

	// noteRole is where a note is carried. Every note in one request uses the
	// same role, so the role is a stable signal of provenance.
	noteRole string

	// taskRole is where the opening message of a task-opened arc is carried.
	// The task is not the user, so a provider with an operator role can take
	// it as one. Empty means user, which every provider accepts.
	taskRole string
}

// encodeTranscript renders a transcript as the messages of one request. The
// system prompt is prepended. Notes are not, since a note belongs at the
// position it was raised.
func (e encoder) encodeTranscript(ctx context.Context, transcript *history.ModelTranscript, systemPrompt string) ([]openAIMessage, error) {
	messages := make([]openAIMessage, 0, len(transcript.Messages)+1)
	if systemPrompt != "" {
		messages = append(messages, textMessage(openAIRoleSystem, systemPrompt))
	}

	for _, message := range transcript.Messages {
		encoded, err := e.encodeMessage(ctx, message)
		if err != nil {
			return nil, err
		}
		messages = append(messages, encoded...)
	}
	return messages, nil
}

// encodeMessage renders one transcript message. An assistant message becomes
// several, since OpenAI carries each of its results in a message of its own.
func (e encoder) encodeMessage(ctx context.Context, message history.ModelMessage) ([]openAIMessage, error) {
	switch m := message.(type) {
	case history.ModelTextMessage:
		role := openAIRoleUser
		switch m.Role() {
		case history.ModelRoleInstruction:
			role = openAIRoleSystem
		case history.ModelRoleTask:
			if e.taskRole != "" {
				role = e.taskRole
			}
		}
		content, err := e.encodeParts(ctx, role, m.Parts)
		if err != nil {
			return nil, err
		}
		return []openAIMessage{content}, nil

	case history.ModelNoteMessage:
		return []openAIMessage{textMessage(e.noteRole, m.Content)}, nil

	case history.ModelAssistantMessage:
		return e.encodeAssistant(m)

	case history.ModelToolMessage:
		content, err := e.encodeParts(ctx, openAIRoleTool, m.Parts)
		if err != nil {
			return nil, err
		}
		content.ToolCallID = e.toolCallID(m.ToolCallID)
		return []openAIMessage{content}, nil
	}
	return nil, fmt.Errorf("cannot encode model message of type %T", message)
}

// encodeParts renders a message's content: a plain string where no part
// carries media the model supports, a content array where the message does.
// Media parts are resolved through the encoder's store — images as image_url
// data URLs, audio as input_audio; with no store, or where the model's
// capabilities exclude media, they become text placeholders, which is what a
// summarizer wants.
func (e encoder) encodeParts(ctx context.Context, role string, parts []events.ContentPart) (openAIMessage, error) {
	supportsMedia := e.caps.SupportsMedia()
	hasMedia := false
	for _, part := range parts {
		if part.Media != nil && supportsMedia {
			hasMedia = true
			break
		}
	}
	if !hasMedia {
		return textMessage(role, events.PartsText(parts)), nil
	}
	encoded := make([]openAIContentPart, 0, len(parts))
	for _, part := range parts {
		if part.Media == nil {
			encoded = append(encoded, openAIContentPart{Type: "text", Text: part.Text})
			continue
		}
		if e.media == nil {
			encoded = append(encoded, openAIContentPart{Type: "text",
				Text: fmt.Sprintf("[%s %s]", part.Media.Mime, part.Media.Key)})
			continue
		}
		data, mime, err := e.media.Get(ctx, part.Media.Key)
		if err != nil {
			return openAIMessage{}, fmt.Errorf("resolve media %s: %w", part.Media.Key, err)
		}
		if mime == "" {
			mime = part.Media.Mime
		}
		switch {
		case strings.HasPrefix(mime, "image/"):
			encoded = append(encoded, openAIContentPart{
				Type:     "image_url",
				ImageURL: &openAIImageURL{URL: "data:" + mime + ";base64," + base64.StdEncoding.EncodeToString(data)},
			})
		case strings.HasPrefix(mime, "audio/"):
			encoded = append(encoded, openAIContentPart{
				Type:       "input_audio",
				InputAudio: &openAIInputAudio{Data: base64.StdEncoding.EncodeToString(data), Format: strings.TrimPrefix(mime, "audio/")},
			})
		default:
			// A mime the Chat Completions API has no part for: a text
			// placeholder, so the model still knows something was attached.
			encoded = append(encoded, openAIContentPart{Type: "text",
				Text: fmt.Sprintf("[%s %s]", mime, part.Media.Key)})
		}
	}
	return openAIMessage{Role: role, Content: encoded}, nil
}

func (e encoder) encodeAssistant(message history.ModelAssistantMessage) ([]openAIMessage, error) {
	encoded := openAIMessage{Role: openAIRoleAssistant}
	if message.Content != "" {
		encoded.Content = message.Content
	}

	for _, call := range message.ToolCalls {
		args, err := json.Marshal(call.Args)
		if err != nil {
			return nil, fmt.Errorf("encode arguments of tool call %s: %w", call.ID, err)
		}
		encoded.ToolCalls = append(encoded.ToolCalls, openAIToolCall{
			ID:       e.toolCallID(call.ID),
			Type:     "function",
			Function: openAIFunctionCall{Name: call.Name, Arguments: string(args)},
		})
	}
	return []openAIMessage{encoded}, nil
}

// toolCallID returns the identifier a call travels under. A call the provider
// issued keeps the provider's own ID. A stand-in the projection synthesized
// never had one, so it gets an ID derived from its log ID.
func (e encoder) toolCallID(logID string) string {
	if vendorID, ok := e.vendorIDs[logID]; ok && vendorID != "" {
		return vendorID
	}
	sum := sha256.Sum256([]byte(logID))
	return "call_" + hex.EncodeToString(sum[:])[:24]
}

func textMessage(role, content string) openAIMessage {
	return openAIMessage{Role: role, Content: content}
}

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

// encodeTools renders the registry as the request's two tool lists. Tools
// activated from the deferred set go to additional where the model's
// capabilities name a native additional-tools channel; otherwise they are
// appended to the top-level list, whose prefix then stays byte-identical
// across activations, which is what a provider's prefix cache keys on.
func encodeTools(set ToolSet, caps Capabilities) (tools, additional []openAITool) {
	if set == nil {
		return nil, nil
	}
	topLevel, deferredActivated := SplitRequestTools(set.All())
	if caps.SupportsAdditionalTools() {
		return encodeToolList(topLevel), encodeToolList(deferredActivated)
	}
	return encodeToolList(append(topLevel, deferredActivated...)), nil
}

// encodeToolList renders one tool list in the wire format.
func encodeToolList(tools []*mcp.Tool) []openAITool {
	encoded := make([]openAITool, 0, len(tools))
	for _, tool := range tools {
		encoded = append(encoded, openAITool{
			Type: "function",
			Function: openAIFunction{
				Name:        tool.Name,
				Description: tool.Description,
				Parameters:  tool.InputSchema,
			},
		})
	}
	return encoded
}
