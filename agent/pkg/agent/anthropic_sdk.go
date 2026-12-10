package agent

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/anthropics/anthropic-sdk-go/v2"
	"github.com/anthropics/anthropic-sdk-go/v2/option"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

// AnthropicSDK is an LLM backed by the official anthropic-sdk-go, speaking the
// Messages API. The transcript encoder is shared with the package's wire
// structs; SDK values cross the boundary by JSON round-trip, so only the
// transport differs. The zero value is not usable; build one with NewAnthropic.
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

// AnthropicOption configures an Anthropic client.
type AnthropicOption func(*AnthropicSDK)

// WithAnthropicBaseURL points the client at a different Messages API root.
func WithAnthropicBaseURL(url string) AnthropicOption {
	return func(a *AnthropicSDK) {
		a.baseURL = strings.TrimSuffix(url, "/")
		a.baseURLSet = true
	}
}

// WithAnthropicHTTPClient supplies the HTTP client the SDK uses for requests.
func WithAnthropicHTTPClient(client *http.Client) AnthropicOption {
	return func(a *AnthropicSDK) { a.httpClient = client }
}

// WithAnthropicMaxTokens sets the max_tokens every request carries, which the
// Messages API requires.
func WithAnthropicMaxTokens(n int) AnthropicOption {
	return func(a *AnthropicSDK) { a.maxTokens = int64(n) }
}

// WithAnthropicCapabilities sets capability defaults of the client for an
// endpoint that differs from the API's baseline. The model's declared
// capabilities override these per field.
func WithAnthropicCapabilities(caps Capabilities) AnthropicOption {
	return func(a *AnthropicSDK) { a.defaultCapabilities = a.defaultCapabilities.Or(caps) }
}

// DefaultCapabilities returns the client's wire-level capability defaults.
func (a *AnthropicSDK) DefaultCapabilities() Capabilities { return a.defaultCapabilities }

// NewAnthropic returns an SDK-based client for one model. The media store is
// required: every client is built for one run, and that run's session store
// is what the encoder resolves media references through. The SDK's own retries
// are off: retry policy belongs to the agent, not the transport.
func NewAnthropic(apiKey, model string, media common.MediaStore, opts ...AnthropicOption) *AnthropicSDK {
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

	completion := &anthropicCompletion{}
	calls := map[int]*anthropicToolCall{}
	partialJSON := map[int]*strings.Builder{}
	var order []int
	tokCounter := 0
	sink := common.SinkFromFunc(func(ctx context.Context, ss ...string) {
		for _, s := range ss {
			tokSink.Consume(ctx, Token{Content: s, Seq: tokCounter})
			tokCounter++
		}
	})
	for stream.Next() {
		event, err := jsonConvert[anthropicEvent](stream.Current())
		if err != nil {
			return nil, err
		}
		if err := applyAnthropicEvent(ctx, completion, calls, partialJSON, &order, event, sink); err != nil {
			return nil, overflowOr(err)
		}
	}
	if err := stream.Err(); err != nil {
		return nil, overflowOr(anthropicSDKError(err))
	}
	for _, index := range order {
		call := calls[index]
		if b, ok := partialJSON[index]; ok {
			call.Input = decodeArguments(b.String())
		}
		completion.toolCalls = append(completion.toolCalls, *call)
	}
	return anthropicAsResponse(a.Model, completion), nil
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
	payload, err := jsonConvert[anthropicResponse](message)
	if err != nil {
		return nil, err
	}
	return anthropicAsResponse(a.Model, completionFromBlocks(payload.ID, payload.Model, payload.Content, payload.StopReason, payload.Usage)), nil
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

// anthropicAsResponse turns a completion into the reply the agent records.
func anthropicAsResponse(model string, completion *anthropicCompletion) *LLMResponse {
	response := &LLMResponse{
		ModelID:    completion.model,
		Content:    completion.content,
		Usage:      completion.usage.tokenUsage(),
		StopReason: completion.stopReason,
	}
	if response.ModelID == "" {
		response.ModelID = model
	}
	if completion.vendorID != "" {
		response.VendorID = &completion.vendorID
	}
	for _, call := range completion.toolCalls {
		response.ToolCalls = append(response.ToolCalls, LLMToolCall{
			VendorID: call.ID,
			ToolName: call.Name,
			Args:     call.Input,
		})
	}
	return response
}
