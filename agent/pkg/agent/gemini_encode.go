package agent

import (
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"context"
	"encoding/base64"
	"fmt"
	"strings"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

// This file is the Gemini half of the encoding step ENCODING.md specifies: it
// turns a ModelTranscript into the systemInstruction and the contents of a
// generateContent request. Gemini speaks only user and model roles, takes the
// system prompt as a separate field, and addresses tool calls by name rather
// than by an ID, so tool results carry functionResponse with the call's name.

const (
	geminiRoleUser  = "user"
	geminiRoleModel = "model"
)

type geminiPart struct {
	Text             string                  `json:"text,omitempty"`
	InlineData       *geminiInlineData       `json:"inlineData,omitempty"`
	FunctionCall     *geminiFunctionCall     `json:"functionCall,omitempty"`
	FunctionResponse *geminiFunctionResponse `json:"functionResponse,omitempty"`
}

type geminiInlineData struct {
	MimeType string `json:"mimeType"`
	Data     string `json:"data"`
}

type geminiFunctionCall struct {
	Name string `json:"name"`
	Args any    `json:"args,omitempty"`
}

type geminiFunctionResponse struct {
	Name     string `json:"name"`
	Response any    `json:"response"`
}

// geminiContent is one entry of the request's `contents` array.
type geminiContent struct {
	Role  string       `json:"role"`
	Parts []geminiPart `json:"parts"`
}

type geminiSystemInstruction struct {
	Parts []geminiPart `json:"parts"`
}

type geminiFunctionDeclaration struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	Parameters  any    `json:"parameters,omitempty"`
}

type geminiTools struct {
	FunctionDeclarations []geminiFunctionDeclaration `json:"functionDeclarations"`
}

// geminiEncoder holds the per-request state of one Gemini encoding.
type geminiEncoder struct {
	// callNames maps a tool call's log ID to the name the call travels under,
	// which is how Gemini addresses a functionResponse to its call.
	callNames map[string]string
	media     common.MediaStore
	caps      Capabilities
}

// geminiCallNames indexes the names a transcript's tool calls carry.
func geminiCallNames(t *history.ModelTranscript) map[string]string {
	names := map[string]string{}
	for _, message := range t.Messages {
		if assistant, ok := message.(history.ModelAssistantMessage); ok {
			for _, call := range assistant.ToolCalls {
				names[call.ID] = call.Name
			}
		}
	}
	return names
}

// encodeTranscript renders a transcript as the systemInstruction and the
// contents of one generateContent request, merging adjacent same-role
// contents.
func (e geminiEncoder) encodeTranscript(ctx context.Context, transcript *history.ModelTranscript, systemPrompt string) (*geminiSystemInstruction, []geminiContent, error) {
	var system []string
	if systemPrompt != "" {
		system = append(system, systemPrompt)
	}

	contents := make([]geminiContent, 0, len(transcript.Messages))
	for _, message := range transcript.Messages {
		if text, ok := message.(history.ModelTextMessage); ok && text.MessageRole == history.ModelRoleInstruction {
			system = append(system, events.PartsText(text.Parts))
			continue
		}
		encoded, err := e.encodeMessage(ctx, message)
		if err != nil {
			return nil, nil, err
		}
		contents = appendGemini(contents, encoded)
	}

	var instruction *geminiSystemInstruction
	if len(system) > 0 {
		instruction = &geminiSystemInstruction{Parts: []geminiPart{{Text: strings.Join(system, "\n\n")}}}
	}
	return instruction, contents, nil
}

// appendGemini appends contents, merging into the last one where the role
// repeats.
func appendGemini(contents []geminiContent, encoded []geminiContent) []geminiContent {
	for _, c := range encoded {
		if n := len(contents); n > 0 && contents[n-1].Role == c.Role {
			contents[n-1].Parts = append(contents[n-1].Parts, c.Parts...)
			continue
		}
		contents = append(contents, c)
	}
	return contents
}

func (e geminiEncoder) encodeMessage(ctx context.Context, message history.ModelMessage) ([]geminiContent, error) {
	switch m := message.(type) {
	case history.ModelTextMessage:
		parts, err := e.encodeParts(ctx, m.Parts)
		if err != nil {
			return nil, err
		}
		return []geminiContent{{Role: geminiRoleUser, Parts: parts}}, nil

	case history.ModelNoteMessage:
		return []geminiContent{{Role: geminiRoleUser, Parts: []geminiPart{{Text: m.Content}}}}, nil

	case history.ModelAssistantMessage:
		return []geminiContent{{Role: geminiRoleModel, Parts: e.encodeAssistant(m)}}, nil

	case history.ModelToolMessage:
		name := e.callNames[m.ToolCallID]
		if name == "" {
			name = m.ToolCallID
		}
		text := events.PartsText(m.Parts)
		response := any(map[string]any{"content": text})
		if m.IsError {
			response = map[string]any{"error": text}
		}
		return []geminiContent{{Role: geminiRoleUser, Parts: []geminiPart{{
			FunctionResponse: &geminiFunctionResponse{Name: name, Response: response},
		}}}}, nil
	}
	return nil, fmt.Errorf("cannot encode model message of type %T", message)
}

func (e geminiEncoder) encodeParts(ctx context.Context, parts []events.ContentPart) ([]geminiPart, error) {
	encoded := make([]geminiPart, 0, len(parts))
	for _, part := range parts {
		if part.Media == nil || !e.caps.SupportsMedia() {
			encoded = append(encoded, geminiPart{Text: part.Text})
			continue
		}
		if e.media == nil {
			encoded = append(encoded, geminiPart{Text: fmt.Sprintf("[%s %s]", part.Media.Mime, part.Media.Key)})
			continue
		}
		data, mime, err := e.media.Get(ctx, part.Media.Key)
		if err != nil {
			return nil, fmt.Errorf("resolve media %s: %w", part.Media.Key, err)
		}
		if mime == "" {
			mime = part.Media.Mime
		}
		encoded = append(encoded, geminiPart{
			InlineData: &geminiInlineData{MimeType: mime, Data: base64.StdEncoding.EncodeToString(data)},
		})
	}
	return encoded, nil
}

func (e geminiEncoder) encodeAssistant(message history.ModelAssistantMessage) []geminiPart {
	parts := make([]geminiPart, 0, len(message.ToolCalls)+1)
	if message.Content != "" {
		parts = append(parts, geminiPart{Text: message.Content})
	}
	for _, call := range message.ToolCalls {
		parts = append(parts, geminiPart{
			FunctionCall: &geminiFunctionCall{Name: call.Name, Args: call.Args},
		})
	}
	return parts
}

// encodeGeminiTools renders the tool set as the request's tools array. Gemini
// has no separate channel for activated deferred tools, so they are appended
// to the one declaration list.
func encodeGeminiTools(set []*mcp.Tool) []geminiTools {
	if set == nil {
		return nil
	}
	all := set
	declarations := make([]geminiFunctionDeclaration, 0, len(all))
	for _, tool := range all {
		declarations = append(declarations, geminiFunctionDeclaration{
			Name:        tool.Name,
			Description: tool.Description,
			Parameters:  tool.InputSchema,
		})
	}
	return []geminiTools{{FunctionDeclarations: declarations}}
}
