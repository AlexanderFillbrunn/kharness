package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	openai "github.com/openai/openai-go/v3"
	"github.com/openai/openai-go/v3/shared"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

// OpenAIChat is an LLM backed by the official openai-go SDK, speaking Chat
// Completions. It is self-contained: nothing in it depends on the Responses
// implementation, so the two can be used and removed independently. The zero
// value is not usable; build one with NewOpenAIChat.
type OpenAIChat struct {
	Model string

	conn                *openAIConn
	media               common.MediaStore
	taskRole            string
	defaultCapabilities Capabilities
}

// NewOpenAIChat returns a Chat Completions client for one model. The media
// store is required: every client is built for one run, and that run's session
// store is what the encoder resolves media references through.
func NewOpenAIChat(apiKey, model string, media common.MediaStore, opts ...LLMClientOption) *OpenAIChat {
	if media == nil {
		panic("NewOpenAIChat: a model client needs a media store")
	}
	llm := &OpenAIChat{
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

var _ LLM = (*OpenAIChat)(nil)

// DefaultCapabilities returns the client's wire-level capability defaults.
func (o *OpenAIChat) DefaultCapabilities() Capabilities { return o.defaultCapabilities }

// BaseURL returns the API root the client is pointed at, empty where the SDK
// default applies.
func (o *OpenAIChat) BaseURL() string { return o.conn.baseURL }

// SetBaseURL points the client at a different API root.
func (o *OpenAIChat) SetBaseURL(url string) { o.conn.setBaseURL(url) }

// SetHTTPClient supplies the HTTP client the SDK uses for requests.
func (o *OpenAIChat) SetHTTPClient(client *http.Client) { o.conn.httpClient = client }

// SetCapabilities sets capability defaults of the client.
func (o *OpenAIChat) SetCapabilities(caps Capabilities) {
	o.defaultCapabilities = o.defaultCapabilities.Or(caps)
}

// SetTaskRole carries task-opened arc openings under the named role.
func (o *OpenAIChat) SetTaskRole(role string) { o.taskRole = role }

// StreamResponse asks the model for one response and streams its text to the
// tokSink as it arrives. The reply itself is returned whole.
func (o *OpenAIChat) StreamResponse(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions, tokSink common.Sink[Token]) (*LLMResponse, error) {
	return o.streamChat(ctx, t, opts, tokSink)
}

// Response asks the model for one response without streaming it.
func (o *OpenAIChat) Response(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) (*LLMResponse, error) {
	return o.callChat(ctx, t, opts)
}

func (o *OpenAIChat) callChat(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) (*LLMResponse, error) {
	messages, tools, err := encodeOpenAI(ctx, t, opts, o.media, o.taskRole, o.defaultCapabilities)
	if err != nil {
		return nil, err
	}
	sdkMessages := make([]openai.ChatCompletionMessageParamUnion, 0, len(messages))
	for _, m := range messages {
		converted, err := jsonConvert[openai.ChatCompletionMessageParamUnion](m)
		if err != nil {
			return nil, err
		}
		sdkMessages = append(sdkMessages, converted)
	}
	params := openai.ChatCompletionNewParams{
		Model:    shared.ChatModel(o.Model),
		Messages: sdkMessages,
	}
	if len(tools) > 0 {
		params.Tools = toChatToolParams(tools)
	}
	completion, err := o.conn.client.Chat.Completions.New(ctx, params)
	if err != nil {
		return nil, overflowOr(sdkLLMError(err))
	}
	return lengthStop(chatResponse(completion, o.Model), string(completion.Choices[0].FinishReason))
}

func (o *OpenAIChat) streamChat(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions, tokSink common.Sink[Token]) (*LLMResponse, error) {
	messages, tools, err := encodeOpenAI(ctx, t, opts, o.media, o.taskRole, o.defaultCapabilities)
	if err != nil {
		return nil, err
	}
	sdkMessages := make([]openai.ChatCompletionMessageParamUnion, 0, len(messages))
	for _, m := range messages {
		converted, err := jsonConvert[openai.ChatCompletionMessageParamUnion](m)
		if err != nil {
			return nil, err
		}
		sdkMessages = append(sdkMessages, converted)
	}
	params := openai.ChatCompletionNewParams{
		Model:         shared.ChatModel(o.Model),
		Messages:      sdkMessages,
		StreamOptions: openai.ChatCompletionStreamOptionsParam{IncludeUsage: openai.Bool(true)},
	}
	if len(tools) > 0 {
		params.Tools = toChatToolParams(tools)
	}
	stream := o.conn.client.Chat.Completions.NewStreaming(ctx, params)
	defer stream.Close()

	reply := &LLMResponse{ModelID: o.Model}
	calls := map[int]*LLMToolCall{}
	rawArgs := map[int]string{}
	var order []int
	tokCounter := 0
	for stream.Next() {
		chunk := stream.Current()
		if chunk.ID != "" {
			vendorID := chunk.ID
			reply.VendorID = &vendorID
		}
		if chunk.Model != "" {
			reply.ModelID = string(chunk.Model)
		}
		if usage := completionUsage(chunk.Usage); usage != nil {
			reply.Usage = usage
		}
		if len(chunk.Choices) == 0 {
			continue
		}
		choice := chunk.Choices[0]
		if choice.FinishReason != "" {
			reply.StopReason = string(choice.FinishReason)
		}
		if choice.Delta.Content != "" {
			reply.Content += choice.Delta.Content
			tokSink.Consume(ctx, Token{Content: choice.Delta.Content, Seq: tokCounter})
			tokCounter++
		}
		for _, delta := range choice.Delta.ToolCalls {
			index := int(delta.Index)
			call, ok := calls[index]
			if !ok {
				call = &LLMToolCall{}
				calls[index] = call
				order = append(order, index)
			}
			if delta.ID != "" {
				call.VendorID = delta.ID
			}
			if delta.Function.Name != "" {
				call.ToolName = delta.Function.Name
			}
			rawArgs[index] += delta.Function.Arguments
		}
	}
	if err := stream.Err(); err != nil {
		return nil, overflowOr(sdkLLMError(err))
	}
	for _, index := range order {
		call := calls[index]
		call.Args = decodeArguments(rawArgs[index])
		reply.ToolCalls = append(reply.ToolCalls, *call)
	}
	return lengthStop(reply, reply.StopReason)
}

// completionUsage maps the SDK's chat usage to the recorded usage; an empty
// usage object means no report, not a zero cost.
func completionUsage(u openai.CompletionUsage) *events.TokenUsage {
	if u.PromptTokens == 0 && u.CompletionTokens == 0 {
		return nil
	}
	return &events.TokenUsage{
		Input:       int(u.PromptTokens),
		CachedInput: int(u.PromptTokensDetails.CachedTokens),
		Output:      int(u.CompletionTokens),
	}
}

func toChatToolParams(tools []openAITool) []openai.ChatCompletionToolUnionParam {
	out := make([]openai.ChatCompletionToolUnionParam, 0, len(tools))
	for _, tool := range tools {
		converted, err := jsonConvert[openai.ChatCompletionToolUnionParam](tool)
		if err == nil {
			out = append(out, converted)
		}
	}
	return out
}

// chatResponse turns an SDK chat completion into the reply the agent records.
func chatResponse(completion *openai.ChatCompletion, fallbackModel string) *LLMResponse {
	response := &LLMResponse{ModelID: string(completion.Model), Usage: completionUsage(completion.Usage)}
	if response.ModelID == "" {
		response.ModelID = fallbackModel
	}
	if completion.ID != "" {
		response.VendorID = &completion.ID
	}
	if len(completion.Choices) > 0 {
		choice := completion.Choices[0]
		response.Content = choice.Message.Content
		response.StopReason = string(choice.FinishReason)
		for _, call := range choice.Message.ToolCalls {
			response.ToolCalls = append(response.ToolCalls, LLMToolCall{
				VendorID: call.ID,
				ToolName: call.Function.Name,
				Args:     decodeArguments(call.Function.Arguments),
			})
		}
	}
	return response
}

// CompactTranscript asks the Chat Completions compaction endpoint to compact
// the transcript itself: the transcript is sent as messages and the
// endpoint's text answer is the summary.
func (o *OpenAIChat) CompactTranscript(ctx context.Context, t history.ModelTranscript) (*LLMResponse, error) {
	messages, err := encodeOpenAICompaction(ctx, &t, o.defaultCapabilities, o.media, o.taskRole)
	if err != nil {
		return nil, err
	}
	payload, err := o.conn.postRaw(ctx, "/compactions", map[string]any{
		"model":    o.Model,
		"messages": messages,
	})
	if err != nil {
		return nil, err
	}
	var completion openai.ChatCompletion
	if err := json.Unmarshal(payload, &completion); err != nil {
		return nil, fmt.Errorf("decode compactions reply: %w", err)
	}
	finishReason := ""
	if len(completion.Choices) > 0 {
		finishReason = string(completion.Choices[0].FinishReason)
	}
	return lengthStop(chatResponse(&completion, o.Model), finishReason)
}
