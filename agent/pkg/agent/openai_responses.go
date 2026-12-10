package agent

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
)

// This file is the Responses API half of the OpenAI client: the request items
// and the streamed events of /responses, alongside the Chat Completions half
// in openai.go. The Responses API carries the conversation as a flat `input`
// list of items — messages, function_call and function_call_output — instead
// of a messages array with per-call tool messages.

// openAIResponsesRequest is the body of a Responses API call.
type openAIResponsesRequest struct {
	Model  string                 `json:"model"`
	Input  []openAIResponsesItem  `json:"input"`
	Tools  []openAITool           `json:"tools,omitempty"`
	Stream bool                   `json:"stream,omitempty"`
}

// isStream reports whether the request asks for a stream, so post can set the
// Accept header without knowing the body's concrete type.
func (r *openAIResponsesRequest) isStream() bool { return r.Stream }

// openAIResponsesItem is one entry of the `input` list or one output item.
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

// openAIResponsesUsage is the usage object of a /responses reply, which counts
// input and output tokens under names the Chat Completions API does not use.
type openAIResponsesUsage struct {
	InputTokens        int `json:"input_tokens"`
	OutputTokens       int `json:"output_tokens"`
	InputTokensDetails struct {
		CachedTokens int `json:"cached_tokens"`
	} `json:"input_tokens_details"`
}

func (u *openAIResponsesUsage) tokenUsage() *events.TokenUsage {
	if u == nil {
		return nil
	}
	return &events.TokenUsage{
		Input:       u.InputTokens,
		CachedInput: u.InputTokensDetails.CachedTokens,
		Output:      u.OutputTokens,
	}
}

// openAIResponsesReply is the non-streamed body of a /responses call.
type openAIResponsesReply struct {
	ID     string                `json:"id"`
	Model  string                `json:"model"`
	Status string                `json:"status"` // completed, incomplete, ...
	Output []openAIResponsesItem `json:"output"`
	Usage  *openAIResponsesUsage `json:"usage"`
	Error  *struct {
		Message string `json:"message"`
		Type    string `json:"type"`
		Code    string `json:"code"`
	} `json:"error"`
}

// responsesCompletion is one /responses reply, however it arrived.
type responsesCompletion struct {
	vendorID     string
	model        string
	content      string
	toolCalls    []openAIToolCall
	finishReason string
	usage        *openAIResponsesUsage
}

func readResponsesReply(body io.Reader) (*responsesCompletion, error) {
	var payload openAIResponsesReply
	if err := json.NewDecoder(body).Decode(&payload); err != nil {
		return nil, fmt.Errorf("decode responses reply: %w", err)
	}
	if payload.Error != nil {
		return nil, &LLMError{Status: http.StatusOK, Type: payload.Error.Type, Code: payload.Error.Code, Message: payload.Error.Message}
	}
	return completionFromResponses(payload), nil
}

func completionFromResponses(payload openAIResponsesReply) *responsesCompletion {
	c := &responsesCompletion{vendorID: payload.ID, model: payload.Model, usage: payload.Usage}
	switch payload.Status {
	case "completed":
		c.finishReason = "stop"
	case "incomplete":
		c.finishReason = "length"
	default:
		c.finishReason = payload.Status
	}
	for _, item := range payload.Output {
		switch item.Type {
		case "message":
			c.content += responsesText(item.Content)
		case "function_call":
			c.toolCalls = append(c.toolCalls, openAIToolCall{
				ID:       item.CallID,
				Type:     "function",
				Function: openAIFunctionCall{Name: item.Name, Arguments: argumentsString(item.Arguments)},
			})
		}
	}
	return c
}

// responsesText extracts the text of a message item's content, which is a
// string or a list of output_text parts.
func responsesText(content any) string {
	switch c := content.(type) {
	case string:
		return c
	case []any:
		var sb strings.Builder
		for _, part := range c {
			if m, ok := part.(map[string]any); ok {
				if t, ok := m["text"].(string); ok {
					sb.WriteString(t)
				}
			}
		}
		return sb.String()
	}
	return ""
}

// openAIResponsesEvent is one server-sent event of a streamed /responses call.
type openAIResponsesEvent struct {
	Type     string                 `json:"type"`
	Delta    string                 `json:"delta"`
	Item     *openAIResponsesItem   `json:"item"`
	Response *openAIResponsesReply  `json:"response"`
	Error    *struct {
		Message string `json:"message"`
		Type    string `json:"type"`
		Code    string `json:"code"`
	} `json:"error"`
}

// readResponsesStream consumes the SSE stream of a /responses call, handing
// each text delta to tokSink as it arrives.
func readResponsesStream(ctx context.Context, body io.Reader, tokSink common.Sink[Token]) (*responsesCompletion, error) {
	completion := &responsesCompletion{}

	tokCounter := 0
	sink := common.SinkFromFunc(func(ctx context.Context, ss ...string) {
		for _, s := range ss {
			tokSink.Consume(ctx, Token{Content: s, Seq: tokCounter})
			tokCounter++
		}
	})

	reader := bufio.NewReader(body)
	for {
		line, err := reader.ReadString('\n')
		if data, ok := sseData(line); ok {
			if data == openAIDoneSentinel {
				break
			}
			var event openAIResponsesEvent
			if err := json.Unmarshal([]byte(data), &event); err != nil {
				return nil, fmt.Errorf("decode stream event: %w", err)
			}
			if event.Error != nil {
				return nil, &LLMError{Status: http.StatusOK, Type: event.Error.Type, Code: event.Error.Code, Message: event.Error.Message}
			}
			switch event.Type {
			case "response.output_text.delta":
				completion.content += event.Delta
				sink.Consume(ctx, event.Delta)
			case "response.output_item.added":
				if event.Item != nil && event.Item.Type == "function_call" {
					completion.toolCalls = append(completion.toolCalls, openAIToolCall{
						ID:       event.Item.CallID,
						Type:     "function",
						Function: openAIFunctionCall{Name: event.Item.Name, Arguments: argumentsString(event.Item.Arguments)},
					})
				}
			case "response.completed":
				if event.Response != nil {
					done := completionFromResponses(*event.Response)
					completion.vendorID = done.vendorID
					completion.model = done.model
					completion.finishReason = done.finishReason
					completion.usage = done.usage
					if len(done.toolCalls) > 0 {
						completion.toolCalls = done.toolCalls
					}
				}
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, fmt.Errorf("read stream: %w", err)
		}
	}
	return completion, nil
}

// asResponsesResponse turns a responses completion into the reply the agent
// records. An `incomplete` status is the output limit, which lengthStop
// classifies: a final length stop may signal the context budget, an
// output-limit stop never does — here it always is one or the other, and the
// provider's status_reason says which; absent that, incomplete is treated as
// a length stop.
func (o *OpenAI) asResponsesResponse(completion *responsesCompletion) (*LLMResponse, error) {
	response := &LLMResponse{
		ModelID:    completion.model,
		Content:    completion.content,
		Usage:      completion.usage.tokenUsage(),
		StopReason: completion.finishReason,
	}
	if response.ModelID == "" {
		response.ModelID = o.Model
	}
	if completion.vendorID != "" {
		response.VendorID = &completion.vendorID
	}
	for _, call := range completion.toolCalls {
		response.ToolCalls = append(response.ToolCalls, LLMToolCall{
			VendorID: call.ID,
			ToolName: call.Function.Name,
			Args:     decodeArguments(call.Function.Arguments),
		})
	}
	return lengthStop(response, completion.finishReason)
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

