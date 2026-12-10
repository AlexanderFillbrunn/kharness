package agent

import (
	"encoding/json"
)

// This file is the request-side half of the Responses API in the OpenAI
// client, alongside the Chat Completions half in openai.go. The Responses API
// carries the conversation as a flat `input` list of items — messages,
// function_call and function_call_output — instead of a messages array with
// per-call tool messages. Replies are read through the SDK's own types in
// openai_sdk.go.

// openAIResponsesItem is one entry of the `input` list.
type openAIResponsesItem struct {
	Type      string           `json:"type,omitempty"` // message, function_call, function_call_output, output_text
	Role      string           `json:"role,omitempty"`
	Content   any              `json:"content,omitempty"`
	CallID    string           `json:"call_id,omitempty"`
	Name      string           `json:"name,omitempty"`
	Arguments any              `json:"arguments,omitempty"`
	Output    any              `json:"output,omitempty"`
	Text      string           `json:"text,omitempty"`
	ID        string           `json:"id,omitempty"`
}

// responsesInput converts Chat Completions messages into the flat input list:
// assistant tool calls become function_call items and tool results become
// function_call_output items addressed by call_id.
func responsesInput(messages []openAIMessage) []openAIResponsesItem {
	items := make([]openAIResponsesItem, 0, len(messages))
	for _, m := range messages {
		switch m.Role {
		case openAIRoleTool:
			output := argumentsString(m.Content)
			items = append(items, openAIResponsesItem{
				Type:   "function_call_output",
				CallID: m.ToolCallID,
				Output: output,
			})
			continue
		case openAIRoleAssistant:
			if m.Content != nil {
				content := m.Content
				if s, ok := content.(string); ok {
					content = []any{map[string]any{"type": "output_text", "text": s}}
				}
				items = append(items, openAIResponsesItem{Type: "message", Role: m.Role, Content: content})
			}
			for _, call := range m.ToolCalls {
				items = append(items, openAIResponsesItem{
					Type:      "function_call",
					CallID:    call.ID,
					Name:      call.Function.Name,
					Arguments: call.Function.Arguments,
				})
			}
		default:
			partType := "input_text"
			if m.Role == openAIRoleAssistant || m.Role == openAIRoleDeveloper || m.Role == openAIRoleSystem {
				partType = "output_text"
			}
			content := m.Content
			if s, ok := content.(string); ok {
				content = []any{map[string]any{"type": partType, "text": s}}
			}
			items = append(items, openAIResponsesItem{Type: "message", Role: m.Role, Content: content})
		}
	}
	return items
}

// argumentsString renders a function call's arguments as the JSON string the
// reply carries; the SDK may hand them back as a decoded object.
func argumentsString(v any) string {
	switch a := v.(type) {
	case string:
		return a
	case nil:
		return ""
	default:
		raw, err := json.Marshal(a)
		if err != nil {
			return ""
		}
		return string(raw)
	}
}

