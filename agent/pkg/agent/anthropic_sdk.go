package agent

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/anthropics/anthropic-sdk-go/v2"
	"github.com/anthropics/anthropic-sdk-go/v2/option"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

// AnthropicSDK is an LLM backed by the official anthropic-sdk-go, speaking the
// Messages API. Requests are rendered by the shared transcript encoder and
// cross into SDK parameter types by JSON round-trip; replies are read through
// the SDK's own message and stream-event types. The zero value is not usable;
// build one with NewAnthropic.
type AnthropicSDK struct {
	Model string

	baseURL    string
	baseURLSet bool
	apiKey     string
	httpClient *http.Client
	client     anthropic.Client
	media      common.MediaStore
	maxTokens  int64

	defaultCapabilities Capabilities
}

// DefaultCapabilities returns the client's wire-level capability defaults.
func (a *AnthropicSDK) DefaultCapabilities() Capabilities { return a.defaultCapabilities }

// SetBaseURL points the client at a different Messages API root.
func (a *AnthropicSDK) SetBaseURL(url string) {
	a.baseURL = strings.TrimSuffix(url, "/")
	a.baseURLSet = true
}

// SetHTTPClient supplies the HTTP client the SDK uses for requests.
func (a *AnthropicSDK) SetHTTPClient(client *http.Client) { a.httpClient = client }

// SetCapabilities sets capability defaults of the client.
func (a *AnthropicSDK) SetCapabilities(caps Capabilities) {
	a.defaultCapabilities = a.defaultCapabilities.Or(caps)
}

// SetTaskRole is a no-op: the Messages API has no operator role, so task
// openings stay `user`, which every provider accepts.
func (a *AnthropicSDK) SetTaskRole(string) {}

// SetAPI is a no-op: this provider speaks a single wire protocol.
func (a *AnthropicSDK) SetAPI(API) {}

// NewAnthropic returns an SDK-based client for one model. The media store is
// required: every client is built for one run, and that run's session store
// is what the encoder resolves media references through. The SDK's own retries
// are off: retry policy belongs to the agent, not the transport.
func NewAnthropic(apiKey, model string, media common.MediaStore, opts ...LLMClientOption) *AnthropicSDK {
	if media == nil {
		panic("NewAnthropic: a model client needs a media store")
	}
	llm := &AnthropicSDK{
		Model:               model,
		apiKey:              apiKey,
		httpClient:          http.DefaultClient,
		media:               media,
		maxTokens:           anthropicDefaultMaxTokens,
		defaultCapabilities: Capabilities{Tools: new(true), Media: new(true)},
	}
	for _, opt := range opts {
		opt(llm)
	}
	clientOpts := []option.RequestOption{
		option.WithAPIKey(llm.apiKey),
		option.WithHTTPClient(llm.httpClient),
		option.WithMaxRetries(0),
	}
	if llm.baseURLSet {
		// No override: the SDK's own default endpoint applies.
		clientOpts = append(clientOpts, option.WithBaseURL(llm.baseURL))
	}
	llm.client = anthropic.NewClient(clientOpts...)
	return llm
}

var _ LLM = (*AnthropicSDK)(nil)

// StreamResponse asks the model for one response and streams its text to the
// tokSink as it arrives. The reply itself is returned whole.
func (a *AnthropicSDK) StreamResponse(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions, tokSink common.Sink[Token]) (*LLMResponse, error) {
	params, err := a.params(ctx, t, opts)
	if err != nil {
		return nil, err
	}
	stream := a.client.Messages.NewStreaming(ctx, params)
	defer stream.Close()

	reply := &LLMResponse{ModelID: a.Model}
	calls := map[int]*LLMToolCall{}
	rawArgs := map[int]string{}
	var order []int
	tokCounter := 0
	for stream.Next() {
		event := stream.Current()
		switch event.Type {
		case "message_start":
			start := event.AsMessageStart()
			if start.Message.ID != "" {
				vendorID := start.Message.ID
				reply.VendorID = &vendorID
			}
			if start.Message.Model != "" {
				reply.ModelID = string(start.Message.Model)
			}
			reply.Usage = anthropicTokenUsage(start.Message.Usage)
		case "content_block_start":
			start := event.AsContentBlockStart()
			if start.ContentBlock.Type == "tool_use" {
				toolUse := start.ContentBlock.AsToolUse()
				index := int(start.Index)
				calls[index] = &LLMToolCall{VendorID: toolUse.ID, ToolName: toolUse.Name}
				order = append(order, index)
			}
		case "content_block_delta":
			delta := event.AsContentBlockDelta()
			index := int(delta.Index)
			switch delta.Delta.Type {
			case "text_delta":
				reply.Content += delta.Delta.Text
				tokSink.Consume(ctx, Token{Content: delta.Delta.Text, Seq: tokCounter})
				tokCounter++
			case "input_json_delta":
				rawArgs[index] += delta.Delta.PartialJSON
			}
		case "message_delta":
			delta := event.AsMessageDelta()
			if delta.Delta.StopReason != "" {
				reply.StopReason = string(delta.Delta.StopReason)
			}
			if delta.Usage.OutputTokens != 0 {
				if reply.Usage == nil {
					reply.Usage = &events.TokenUsage{}
				}
				reply.Usage.Output = int(delta.Usage.OutputTokens)
			}
		}
	}
	if err := stream.Err(); err != nil {
		return nil, overflowOr(anthropicSDKError(err))
	}
	for _, index := range order {
		call := calls[index]
		call.Args = decodeArguments(rawArgs[index])
		reply.ToolCalls = append(reply.ToolCalls, *call)
	}
	return reply, nil
}

// Response asks the model for one response without streaming it.
func (a *AnthropicSDK) Response(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) (*LLMResponse, error) {
	params, err := a.params(ctx, t, opts)
	if err != nil {
		return nil, err
	}
	message, err := a.client.Messages.New(ctx, params)
	if err != nil {
		return nil, overflowOr(anthropicSDKError(err))
	}
	return anthropicMessageResponse(message, a.Model), nil
}

// params renders the transcript with the shared encoder into SDK request
// params.
func (a *AnthropicSDK) params(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) (anthropic.MessageNewParams, error) {
	if opts == nil {
		opts = &LLMOptions{}
	}
	enc := anthropicEncoder{vendorIDs: vendorToolCallIDs(t), media: a.media, caps: opts.Capabilities}
	system, messages, err := enc.encodeTranscript(ctx, t, opts.SystemPrompt)
	if err != nil {
		return anthropic.MessageNewParams{}, err
	}

	sdkMessages := make([]anthropic.MessageParam, 0, len(messages))
	for _, m := range messages {
		converted, err := jsonConvert[anthropic.MessageParam](m)
		if err != nil {
			return anthropic.MessageNewParams{}, err
		}
		sdkMessages = append(sdkMessages, converted)
	}

	params := anthropic.MessageNewParams{
		Model:     anthropic.Model(a.Model),
		MaxTokens: a.maxTokens,
		Messages:  sdkMessages,
	}
	if system != "" {
		params.System = []anthropic.TextBlockParam{{Text: system}}
	}
	if opts.Tools != nil {
		tools := encodeAnthropicTools(opts.Tools)
		params.Tools = make([]anthropic.ToolUnionParam, 0, len(tools))
		for _, tool := range tools {
			schema, err := jsonConvert[anthropic.ToolInputSchemaParam](tool.InputSchema)
			if err != nil {
				return anthropic.MessageNewParams{}, err
			}
			params.Tools = append(params.Tools, anthropic.ToolUnionParam{
				OfTool: &anthropic.ToolParam{
					Name:        tool.Name,
					Description: anthropic.String(tool.Description),
					InputSchema: schema,
				},
			})
		}
	}
	return params, nil
}

// anthropicSDKError maps an anthropic-sdk-go error into the typed LLMError,
// carrying the status, code, type and message the SDK parsed out of the
// provider's error body.
func anthropicSDKError(err error) error {
	var sdkErr *anthropic.Error
	if errors.As(err, &sdkErr) {
		return &LLMError{Status: sdkErr.StatusCode, Type: string(sdkErr.Type()), Message: sdkErr.Message}
	}
	return &LLMError{Message: err.Error()}
}

// anthropicTokenUsage maps the SDK's usage to the recorded usage; an empty
// usage object means no report, not a zero cost.
func anthropicTokenUsage(u anthropic.Usage) *events.TokenUsage {
	if u.InputTokens == 0 && u.OutputTokens == 0 {
		return nil
	}
	return &events.TokenUsage{
		Input:       int(u.InputTokens),
		CachedInput: int(u.CacheReadInputTokens),
		Output:      int(u.OutputTokens),
	}
}

// anthropicMessageResponse turns a non-streamed SDK message into the reply the
// agent records. The model the provider reports is preferred over the one that
// was asked for, so the log names the model that ran rather than an alias.
func anthropicMessageResponse(message *anthropic.Message, fallbackModel string) *LLMResponse {
	reply := &LLMResponse{
		ModelID:    string(message.Model),
		StopReason: string(message.StopReason),
		Usage:      anthropicTokenUsage(message.Usage),
	}
	if reply.ModelID == "" {
		reply.ModelID = fallbackModel
	}
	if message.ID != "" {
		vendorID := message.ID
		reply.VendorID = &vendorID
	}
	for _, block := range message.Content {
		switch block.Type {
		case "text":
			reply.Content += block.AsText().Text
		case "tool_use":
			toolUse := block.AsToolUse()
			reply.ToolCalls = append(reply.ToolCalls, LLMToolCall{
				VendorID: toolUse.ID,
				ToolName: toolUse.Name,
				Args:     decodeArguments(string(toolUse.Input)),
			})
		}
	}
	return reply
}
