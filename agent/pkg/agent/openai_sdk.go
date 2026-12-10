package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	openai "github.com/openai/openai-go/v3"
	"github.com/openai/openai-go/v3/option"
	"github.com/openai/openai-go/v3/responses"
	"github.com/openai/openai-go/v3/shared"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

// OpenAISDK is an LLM backed by the official openai-go SDK, speaking Chat
// Completions by default and the Responses API where WithSDKAPI says so. The
// transcript encoders are shared with the legacy client; SDK values cross the
// boundary by JSON round-trip, so only the transport differs. The zero value
// is not usable; build one with NewOpenAI.
type OpenAISDK struct {
	Model string
	api   API

	baseURL    string
	baseURLSet bool
	apiKey     string
	httpClient *http.Client
	client     openai.Client
	media      common.MediaStore
	taskRole   string

	defaultCapabilities Capabilities
}

// OpenAISDKOption configures an OpenAISDK client.
type OpenAISDKOption func(*OpenAISDK)

// WithSDKBaseURL points the client at an OpenAI-compatible endpoint.
func WithSDKBaseURL(url string) OpenAISDKOption {
	return func(o *OpenAISDK) {
		o.baseURL = strings.TrimSuffix(url, "/")
		o.baseURLSet = true
	}
}

// WithSDKAPI selects the wire protocol: APIOpenAIChat (the default) or
// APIOpenAIResponses.
func WithSDKAPI(api API) OpenAISDKOption {
	return func(o *OpenAISDK) { o.api = api }
}

// WithSDKHTTPClient supplies the HTTP client the SDK uses for requests.
func WithSDKHTTPClient(client *http.Client) OpenAISDKOption {
	return func(o *OpenAISDK) { o.httpClient = client }
}

// WithSDKCapabilities sets capability defaults of the client. The model's
// declared capabilities override these per field.
func WithSDKCapabilities(caps Capabilities) OpenAISDKOption {
	return func(o *OpenAISDK) { o.defaultCapabilities = o.defaultCapabilities.Or(caps) }
}

// WithSDKTaskRole carries the opening message of a task-opened arc under the
// named role rather than `user`, for providers with an operator role such as
// `developer`. The role must be one OpenAI accepts: user, developer or
// system; anything else panics here rather than at request time.
func WithSDKTaskRole(role string) OpenAISDKOption {
	return func(o *OpenAISDK) {
		switch role {
		case openAIRoleUser, openAIRoleDeveloper, openAIRoleSystem:
			o.taskRole = role
		default:
			panic(fmt.Sprintf("not an OpenAI message role: %q", role))
		}
	}
}

// DefaultCapabilities returns the client's wire-level capability defaults.
func (o *OpenAISDK) DefaultCapabilities() Capabilities { return o.defaultCapabilities }

// BaseURL returns the API root the client is pointed at.
func (o *OpenAISDK) BaseURL() string { return o.baseURL }

// NewOpenAI returns an SDK-based client for one model. The media store is
// required: every client is built for one run, and that run's session store
// is what the encoder resolves media references through. The SDK's own
// retries are off: a retried tool-calling request is not the same request, and
// retry policy belongs to the agent, not the transport.
func NewOpenAI(apiKey, model string, media common.MediaStore, opts ...OpenAISDKOption) *OpenAISDK {
	if media == nil {
		panic("NewOpenAI: a model client needs a media store")
	}
	llm := &OpenAISDK{
		Model:               model,
		api:                 APIOpenAIChat,
		apiKey:              apiKey,
		httpClient:          http.DefaultClient,
		media:               media,
		defaultCapabilities: Capabilities{Tools: new(true)},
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
	llm.client = openai.NewClient(clientOpts...)
	return llm
}

var _ LLM = (*OpenAISDK)(nil)

// StreamResponse asks the model for one response and streams its text to the
// tokSink as it arrives. The reply itself is returned whole.
func (o *OpenAISDK) StreamResponse(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions, tokSink common.Sink[Token]) (*LLMResponse, error) {
	if o.api == APIOpenAIResponses {
		return o.streamResponses(ctx, t, opts, tokSink)
	}
	return o.streamChat(ctx, t, opts, tokSink)
}

// Response asks the model for one response without streaming it.
func (o *OpenAISDK) Response(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) (*LLMResponse, error) {
	if o.api == APIOpenAIResponses {
		return o.callResponses(ctx, t, opts)
	}
	return o.callChat(ctx, t, opts)
}

// sdkEncode renders the transcript and tools with the shared encoders.
func (o *OpenAISDK) sdkEncode(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) ([]openAIMessage, []openAITool, error) {
	if opts == nil {
		opts = &LLMOptions{}
	}
	enc := encoder{vendorIDs: vendorToolCallIDs(t), noteRole: openAIRoleDeveloper, taskRole: o.taskRole, media: o.media, caps: opts.Capabilities}
	messages, err := enc.encodeTranscript(ctx, t, opts.SystemPrompt)
	if err != nil {
		return nil, nil, err
	}
	tools, additional := encodeTools(opts.Tools, opts.Capabilities)
	tools = append(tools, additional...)
	return messages, tools, nil
}

// jsonConvert round-trips a wire value through JSON into an SDK type, so the
// encoders keep producing the package's own structs and only the transport
// changes.
func jsonConvert[T any](v any) (T, error) {
	var out T
	raw, err := json.Marshal(v)
	if err != nil {
		return out, err
	}
	err = json.Unmarshal(raw, &out)
	return out, err
}

// sdkLLMError maps an openai-go error into the typed LLMError, carrying the
// status, code, type and message the SDK parsed out of the provider's error
// body.
func sdkLLMError(err error) error {
	var sdkErr *openai.Error
	if errors.As(err, &sdkErr) {
		return &LLMError{Status: sdkErr.StatusCode, Type: sdkErr.Type, Code: sdkErr.Code, Message: sdkErr.Message}
	}
	// A mid-stream error arrives wrapped in prose; the provider's error
	// object is embedded as JSON in it.
	msg := err.Error()
	if i := strings.Index(msg, "{"); i >= 0 {
		var payload struct {
			Code    string `json:"code"`
			Message string `json:"message"`
			Type    string `json:"type"`
		}
		if jerr := json.Unmarshal([]byte(msg[i:]), &payload); jerr == nil && payload.Message != "" {
			return &LLMError{Status: http.StatusOK, Type: payload.Type, Code: payload.Code, Message: payload.Message}
		}
	}
	return &LLMError{Message: msg}
}

func (o *OpenAISDK) callChat(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) (*LLMResponse, error) {
	messages, tools, err := o.sdkEncode(ctx, t, opts)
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
	completion, err := o.client.Chat.Completions.New(ctx, params)
	if err != nil {
		return nil, overflowOr(sdkLLMError(err))
	}
	return lengthStop(chatResponse(completion, o.Model), string(completion.Choices[0].FinishReason))
}

func (o *OpenAISDK) streamChat(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions, tokSink common.Sink[Token]) (*LLMResponse, error) {
	messages, tools, err := o.sdkEncode(ctx, t, opts)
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
	stream := o.client.Chat.Completions.NewStreaming(ctx, params)
	defer stream.Close()

	completion := &openAICompletion{}
	calls := map[int]*openAIToolCall{}
	var order []int
	tokCounter := 0
	sink := common.SinkFromFunc(func(ctx context.Context, ss ...string) {
		for _, s := range ss {
			tokSink.Consume(ctx, Token{Content: s, Seq: tokCounter})
			tokCounter++
		}
	})
	for stream.Next() {
		chunk, err := jsonConvert[openAIChunk](stream.Current())
		if err != nil {
			return nil, err
		}
		if err := applyChunk(ctx, completion, calls, &order, chunk, sink); err != nil {
			return nil, overflowOr(err)
		}
	}
	if err := stream.Err(); err != nil {
		return nil, overflowOr(sdkLLMError(err))
	}
	for _, index := range order {
		completion.toolCalls = append(completion.toolCalls, *calls[index])
	}
	if completion.usage != nil && completion.usage.PromptTokens == 0 && completion.usage.CompletionTokens == 0 {
		// An endpoint that ignores stream_options reports an empty usage
		// object; that is no report, not a zero cost.
		completion.usage = nil
	}
	return lengthStop(openAIAsResponse(o.Model, completion), completion.finishReason)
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
	converted, err := jsonConvert[openAICompletionPayload](completion)
	if err != nil {
		return &LLMResponse{ModelID: fallbackModel}
	}
	return openAIAsResponse(fallbackModel, payloadCompletion(converted))
}

// openAICompletionPayload mirrors the wire fields of an SDK chat completion.
type openAICompletionPayload struct {
	ID      string `json:"id"`
	Model   string `json:"model"`
	Choices []struct {
		Message struct {
			Content   string           `json:"content"`
			ToolCalls []openAIToolCall `json:"tool_calls"`
		} `json:"message"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Usage *openAIUsage `json:"usage"`
}

func payloadCompletion(p openAICompletionPayload) *openAICompletion {
	if len(p.Choices) == 0 {
		return &openAICompletion{vendorID: p.ID, model: p.Model, usage: p.Usage}
	}
	choice := p.Choices[0]
	return &openAICompletion{
		vendorID:     p.ID,
		model:        p.Model,
		content:      choice.Message.Content,
		toolCalls:    choice.Message.ToolCalls,
		finishReason: choice.FinishReason,
		usage:        p.Usage,
	}
}

func (o *OpenAISDK) responsesParams(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) (responses.ResponseNewParams, error) {
	messages, tools, err := o.sdkEncode(ctx, t, opts)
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

func (o *OpenAISDK) callResponses(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) (*LLMResponse, error) {
	params, err := o.responsesParams(ctx, t, opts)
	if err != nil {
		return nil, err
	}
	reply, err := o.client.Responses.New(ctx, params)
	if err != nil {
		return nil, overflowOr(sdkLLMError(err))
	}
	payload, err := jsonConvert[openAIResponsesReply](reply)
	if err != nil {
		return nil, err
	}
	return responsesAsResponse(o.Model, completionFromResponses(payload))
}

func (o *OpenAISDK) streamResponses(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions, tokSink common.Sink[Token]) (*LLMResponse, error) {
	params, err := o.responsesParams(ctx, t, opts)
	if err != nil {
		return nil, err
	}
	stream := o.client.Responses.NewStreaming(ctx, params)
	defer stream.Close()

	completion := &responsesCompletion{}
	tokCounter := 0
	sink := common.SinkFromFunc(func(ctx context.Context, ss ...string) {
		for _, s := range ss {
			tokSink.Consume(ctx, Token{Content: s, Seq: tokCounter})
			tokCounter++
		}
	})
	for stream.Next() {
		event, err := jsonConvert[openAIResponsesEvent](stream.Current())
		if err != nil {
			return nil, err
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
	if err := stream.Err(); err != nil {
		return nil, overflowOr(sdkLLMError(err))
	}
	return responsesAsResponse(o.Model, completion)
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

// CompactTranscript asks the provider's compaction endpoint to compact the
// transcript itself, which is what the provider compaction method needs: the
// transcript is sent as messages and the endpoint's text answer is the
// summary. The compactions endpoint is not in the SDK's typed services, so
// this one call goes over the SDK's HTTP client directly, in Chat Completions
// shape.
func (o *OpenAISDK) CompactTranscript(ctx context.Context, t history.ModelTranscript, caps Capabilities) (*LLMResponse, error) {
	enc := encoder{vendorIDs: vendorToolCallIDs(&t), noteRole: openAIRoleDeveloper, taskRole: o.taskRole, media: o.media, caps: o.defaultCapabilities.Or(caps)}
	messages, err := enc.encodeTranscript(ctx, &t, "")
	if err != nil {
		return nil, fmt.Errorf("encode transcript: %w", err)
	}

	body, err := json.Marshal(map[string]any{
		"model":    o.Model,
		"messages": messages,
	})
	if err != nil {
		return nil, fmt.Errorf("marshal compaction request: %w", err)
	}
	baseURL := o.baseURL
	if baseURL == "" {
		baseURL = openAIDefaultBaseURL
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/compactions", bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+o.apiKey)

	httpClient := o.httpClient
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("call compactions endpoint: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, overflowOr(&LLMError{Status: resp.StatusCode, Message: resp.Status})
	}
	payload, err := jsonConvert[openAICompletionPayload](json.RawMessage(mustReadAll(resp.Body)))
	if err != nil {
		return nil, err
	}
	return lengthStop(openAIAsResponse(o.Model, payloadCompletion(payload)), payloadFinish(payload))
}

func payloadFinish(p openAICompletionPayload) string {
	if len(p.Choices) == 0 {
		return ""
	}
	return p.Choices[0].FinishReason
}

func mustReadAll(r io.Reader) []byte {
	raw, _ := io.ReadAll(r)
	return raw
}
