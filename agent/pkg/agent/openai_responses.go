package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/openai/openai-go/v3/responses"
	"github.com/openai/openai-go/v3/shared"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

// This file is the Responses API implementation, self-contained: the client
// type, its request items and its streamed events. Nothing here depends on the
// Chat Completions implementation in openai_chat.go, so the two can be used and
// removed independently. The Responses API carries the conversation as a flat
// `input` list of items — messages, function_call and function_call_output —
// instead of a messages array with per-call tool messages.

// OpenAIResponses is an LLM backed by the official openai-go SDK, speaking the
// Responses API. The zero value is not usable; build one with
// NewOpenAIResponses.
type OpenAIResponses struct {
	Model string

	conn                *openAIConn
	media               common.MediaStore
	taskRole            string
	defaultCapabilities Capabilities
}

// NewOpenAIResponses returns a Responses API client for one model. The media
// store is required: every client is built for one run, and that run's session
// store is what the encoder resolves media references through.
func NewOpenAIResponses(apiKey, model string, media common.MediaStore, opts ...LLMClientOption) *OpenAIResponses {
	if media == nil {
		panic("NewOpenAIResponses: a model client needs a media store")
	}
	llm := &OpenAIResponses{
		Model:               model,
		conn:                newOpenAIConn(apiKey, http.DefaultClient),
		media:               media,
		defaultCapabilities: Capabilities{Tools: new(true)},
	}
	for _, opt := range opts {
		opt(llm)
	}
	llm.conn.build()
	return llm
}

var _ LLM = (*OpenAIResponses)(nil)

// DefaultCapabilities returns the client's wire-level capability defaults.
func (o *OpenAIResponses) DefaultCapabilities() Capabilities { return o.defaultCapabilities }

// BaseURL returns the API root the client is pointed at, empty where the SDK
// default applies.
func (o *OpenAIResponses) BaseURL() string { return o.conn.baseURL }

// SetBaseURL points the client at a different API root.
func (o *OpenAIResponses) SetBaseURL(url string) { o.conn.setBaseURL(url) }

// SetHTTPClient supplies the HTTP client the SDK uses for requests.
func (o *OpenAIResponses) SetHTTPClient(client *http.Client) { o.conn.httpClient = client }

// SetCapabilities sets capability defaults of the client.
func (o *OpenAIResponses) SetCapabilities(caps Capabilities) {
	o.defaultCapabilities = o.defaultCapabilities.Or(caps)
}

// SetTaskRole carries task-opened arc openings under the named role.
func (o *OpenAIResponses) SetTaskRole(role string) { o.taskRole = role }

// StreamResponse asks the model for one response and streams its text to the
// tokSink as it arrives. The reply itself is returned whole.
func (o *OpenAIResponses) StreamResponse(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions, tokSink common.Sink[Token]) (*LLMResponse, error) {
	return o.streamResponses(ctx, t, opts, tokSink)
}

// Response asks the model for one response without streaming it.
func (o *OpenAIResponses) Response(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) (*LLMResponse, error) {
	return o.callResponses(ctx, t, opts)
}

func (o *OpenAIResponses) responsesParams(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) (responses.ResponseNewParams, error) {
	messages, tools, err := encodeOpenAI(ctx, t, opts, o.media, o.taskRole)
	if err != nil {
		return responses.ResponseNewParams{}, err
	}
	input := make(responses.ResponseInputParam, 0, len(messages))
	for _, item := range responsesInput(messages) {
		converted, err := jsonConvert[responses.ResponseInputItemUnionParam](item)
		if err != nil {
			return responses.ResponseNewParams{}, err
		}
		input = append(input, converted)
	}
	params := responses.ResponseNewParams{
		Model: shared.ResponsesModel(o.Model),
		Input: responses.ResponseNewParamsInputUnion{OfInputItemList: input},
	}
	if len(tools) > 0 {
		params.Tools = toResponseToolParams(tools)
	}
	return params, nil
}

func (o *OpenAIResponses) callResponses(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) (*LLMResponse, error) {
	params, err := o.responsesParams(ctx, t, opts)
	if err != nil {
		return nil, err
	}
	reply, err := o.conn.client.Responses.New(ctx, params)
	if err != nil {
		return nil, overflowOr(sdkLLMError(err))
	}
	return lengthStop(responsesReplyResponse(reply, o.Model), responsesFinish(reply.Status))
}

func (o *OpenAIResponses) streamResponses(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions, tokSink common.Sink[Token]) (*LLMResponse, error) {
	params, err := o.responsesParams(ctx, t, opts)
	if err != nil {
		return nil, err
	}
	stream := o.conn.client.Responses.NewStreaming(ctx, params)
	defer stream.Close()

	reply := &LLMResponse{}
	status := responses.ResponseStatus("")
	tokCounter := 0
	for stream.Next() {
		event := stream.Current()
		switch event.Type {
		case "response.output_text.delta":
			reply.Content += event.Delta
			tokSink.Consume(ctx, Token{Content: event.Delta, Seq: tokCounter})
			tokCounter++
		case "response.output_item.added":
			if event.Item.Type == "function_call" {
				call := event.Item.AsFunctionCall()
				reply.ToolCalls = append(reply.ToolCalls, LLMToolCall{
					VendorID: call.CallID,
					ToolName: call.Name,
					Args:     decodeArguments(call.Arguments),
				})
			}
		case "response.completed":
			status = event.Response.Status
			final := responsesReplyResponse(&event.Response, o.Model)
			if final.ModelID != "" {
				reply.ModelID = final.ModelID
			}
			if final.VendorID != nil {
				reply.VendorID = final.VendorID
			}
			reply.StopReason = final.StopReason
			reply.Usage = final.Usage
			if len(final.ToolCalls) > 0 {
				reply.ToolCalls = final.ToolCalls
			}
		}
	}
	if err := stream.Err(); err != nil {
		return nil, overflowOr(sdkLLMError(err))
	}
	if reply.ModelID == "" {
		reply.ModelID = o.Model
	}
	return lengthStop(reply, responsesFinish(status))
}

// responsesFinish maps the Responses API status to the stop reason the agent
// records: completed is a normal stop, incomplete is a length stop.
func responsesFinish(status responses.ResponseStatus) string {
	switch status {
	case responses.ResponseStatusCompleted:
		return "stop"
	case responses.ResponseStatusIncomplete:
		return "length"
	default:
		return string(status)
	}
}

// responsesReplyResponse turns a non-streamed SDK reply into the reply the
// agent records.
func responsesReplyResponse(reply *responses.Response, fallbackModel string) *LLMResponse {
	response := &LLMResponse{ModelID: string(reply.Model), StopReason: responsesFinish(reply.Status)}
	if response.ModelID == "" {
		response.ModelID = fallbackModel
	}
	if reply.ID != "" {
		response.VendorID = &reply.ID
	}
	if reply.Usage.InputTokens != 0 || reply.Usage.OutputTokens != 0 {
		response.Usage = &events.TokenUsage{
			Input:       int(reply.Usage.InputTokens),
			CachedInput: int(reply.Usage.InputTokensDetails.CachedTokens),
			Output:      int(reply.Usage.OutputTokens),
		}
	}
	for _, item := range reply.Output {
		switch item.Type {
		case "message":
			message := item.AsMessage()
			for _, part := range message.Content {
				if text := part.AsOutputText(); text.Text != "" {
					response.Content += text.Text
				}
			}
		case "function_call":
			call := item.AsFunctionCall()
			response.ToolCalls = append(response.ToolCalls, LLMToolCall{
				VendorID: call.CallID,
				ToolName: call.Name,
				Args:     decodeArguments(call.Arguments),
			})
		}
	}
	return response
}

func toResponseToolParams(tools []openAITool) []responses.ToolUnionParam {
	out := make([]responses.ToolUnionParam, 0, len(tools))
	for _, tool := range tools {
		converted, err := jsonConvert[responses.ToolUnionParam](tool)
		if err == nil {
			out = append(out, converted)
		}
	}
	return out
}

// CompactTranscript asks the Responses compaction endpoint to compact the
// transcript: the transcript goes as the flat input list the Responses API
// uses, and the reply is read like any other Responses reply.
func (o *OpenAIResponses) CompactTranscript(ctx context.Context, t history.ModelTranscript, caps Capabilities) (*LLMResponse, error) {
	messages, err := encodeOpenAICompaction(ctx, &t, caps, o.defaultCapabilities, o.media, o.taskRole)
	if err != nil {
		return nil, err
	}
	payload, err := o.conn.postRaw(ctx, "/responses/compact", map[string]any{
		"model": o.Model,
		"input": responsesInput(messages),
	})
	if err != nil {
		return nil, err
	}
	var reply responses.Response
	if err := json.Unmarshal(payload, &reply); err != nil {
		return nil, fmt.Errorf("decode compact reply: %w", err)
	}
	return lengthStop(responsesReplyResponse(&reply, o.Model), responsesFinish(reply.Status))
}

// openAIResponsesItem is one entry of the `input` list.
type openAIResponsesItem struct {
	Type      string `json:"type,omitempty"` // message, function_call, function_call_output, output_text
	Role      string `json:"role,omitempty"`
	Content   any    `json:"content,omitempty"`
	CallID    string `json:"call_id,omitempty"`
	Name      string `json:"name,omitempty"`
	Arguments any    `json:"arguments,omitempty"`
	Output    any    `json:"output,omitempty"`
	Text      string `json:"text,omitempty"`
	ID        string `json:"id,omitempty"`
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
