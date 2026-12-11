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
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

// openAIBase is what the two OpenAI wire protocols share: one SDK client, the
// endpoint and credential, the media store the encoder resolves references
// through, and the option knobs. Requests are rendered by the shared
// transcript encoders and cross into SDK parameter types by JSON round-trip;
// replies are read through the SDK's own types. The zero value is not usable;
// build one with newOpenAIBase.
type openAIBase struct {
	Model string

	baseURL    string
	baseURLSet bool
	apiKey     string
	httpClient *http.Client
	client     openai.Client
	media      common.MediaStore
	taskRole   string

	defaultCapabilities Capabilities
}

// OpenAIChat is an LLM speaking OpenAI Chat Completions. The zero value is not
// usable; build one with NewOpenAIChat.
type OpenAIChat struct{ *openAIBase }

// OpenAIResponses is an LLM speaking the OpenAI Responses API. The zero value
// is not usable; build one with NewOpenAIResponses.
type OpenAIResponses struct{ *openAIBase }

// DefaultCapabilities returns the client's wire-level capability defaults.
func (o *openAIBase) DefaultCapabilities() Capabilities { return o.defaultCapabilities }

// BaseURL returns the API root the client is pointed at, empty where the SDK
// default applies.
func (o *openAIBase) BaseURL() string { return o.baseURL }

// SetBaseURL points the client at a different API root.
func (o *openAIBase) SetBaseURL(url string) {
	o.baseURL = strings.TrimSuffix(url, "/")
	o.baseURLSet = true
}

// SetHTTPClient supplies the HTTP client the SDK uses for requests.
func (o *openAIBase) SetHTTPClient(client *http.Client) { o.httpClient = client }

// SetCapabilities sets capability defaults of the client.
func (o *openAIBase) SetCapabilities(caps Capabilities) {
	o.defaultCapabilities = o.defaultCapabilities.Or(caps)
}

// SetTaskRole carries task-opened arc openings under the named role.
func (o *openAIBase) SetTaskRole(role string) { o.taskRole = role }

// newOpenAIBase returns the shared client state for one model. The media store
// is required: every client is built for one run, and that run's session store
// is what the encoder resolves media references through. The SDK's own retries
// are off: a retried tool-calling request is not the same request, and retry
// policy belongs to the agent, not the transport.
func newOpenAIBase(apiKey, model string, media common.MediaStore, opts ...LLMClientOption) *openAIBase {
	if media == nil {
		panic("NewOpenAI: a model client needs a media store")
	}
	base := &openAIBase{
		Model:               model,
		apiKey:              apiKey,
		httpClient:          http.DefaultClient,
		media:               media,
		defaultCapabilities: Capabilities{Tools: new(true)},
	}
	for _, opt := range opts {
		opt(base)
	}
	clientOpts := []option.RequestOption{
		option.WithAPIKey(base.apiKey),
		option.WithHTTPClient(base.httpClient),
		option.WithMaxRetries(0),
	}
	if base.baseURLSet {
		// No override: the SDK's own default endpoint applies.
		clientOpts = append(clientOpts, option.WithBaseURL(base.baseURL))
	}
	base.client = openai.NewClient(clientOpts...)
	return base
}

// NewOpenAIChat returns a Chat Completions client for one model.
func NewOpenAIChat(apiKey, model string, media common.MediaStore, opts ...LLMClientOption) *OpenAIChat {
	return &OpenAIChat{newOpenAIBase(apiKey, model, media, opts...)}
}

// NewOpenAIResponses returns a Responses API client for one model.
func NewOpenAIResponses(apiKey, model string, media common.MediaStore, opts ...LLMClientOption) *OpenAIResponses {
	return &OpenAIResponses{newOpenAIBase(apiKey, model, media, opts...)}
}

var (
	_ LLM = (*OpenAIChat)(nil)
	_ LLM = (*OpenAIResponses)(nil)
)

// StreamResponse asks the model for one response and streams its text to the
// tokSink as it arrives. The reply itself is returned whole.
func (o *OpenAIChat) StreamResponse(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions, tokSink common.Sink[Token]) (*LLMResponse, error) {
	return o.streamChat(ctx, t, opts, tokSink)
}

// Response asks the model for one response without streaming it.
func (o *OpenAIChat) Response(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) (*LLMResponse, error) {
	return o.callChat(ctx, t, opts)
}

// StreamResponse asks the model for one response and streams its text to the
// tokSink as it arrives. The reply itself is returned whole.
func (o *OpenAIResponses) StreamResponse(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions, tokSink common.Sink[Token]) (*LLMResponse, error) {
	return o.streamResponses(ctx, t, opts, tokSink)
}

// Response asks the model for one response without streaming it.
func (o *OpenAIResponses) Response(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) (*LLMResponse, error) {
	return o.callResponses(ctx, t, opts)
}

// sdkEncode renders the transcript and tools with the shared encoders.
func (o *openAIBase) sdkEncode(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) ([]openAIMessage, []openAITool, error) {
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

func (o *OpenAIChat) callChat(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) (*LLMResponse, error) {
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

func (o *OpenAIChat) streamChat(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions, tokSink common.Sink[Token]) (*LLMResponse, error) {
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

func (o *OpenAIResponses) responsesParams(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) (responses.ResponseNewParams, error) {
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

func (o *OpenAIResponses) callResponses(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) (*LLMResponse, error) {
	params, err := o.responsesParams(ctx, t, opts)
	if err != nil {
		return nil, err
	}
	reply, err := o.client.Responses.New(ctx, params)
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
	stream := o.client.Responses.NewStreaming(ctx, params)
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

// encodeCompactionInput renders the transcript for a compaction call: no
// system prompt and no tools, just the conversation.
func (o *openAIBase) encodeCompactionInput(ctx context.Context, t *history.ModelTranscript, caps Capabilities) ([]openAIMessage, error) {
	enc := encoder{vendorIDs: vendorToolCallIDs(t), noteRole: openAIRoleDeveloper, taskRole: o.taskRole, media: o.media, caps: o.defaultCapabilities.Or(caps)}
	messages, err := enc.encodeTranscript(ctx, t, "")
	if err != nil {
		return nil, fmt.Errorf("encode transcript: %w", err)
	}
	return messages, nil
}

// postRaw issues one raw POST against the provider's API root. The compaction
// endpoints are not in the SDK's typed services, so they go over the SDK's
// HTTP client directly.
func (o *openAIBase) postRaw(ctx context.Context, path string, body any) ([]byte, error) {
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("marshal request: %w", err)
	}
	baseURL := o.baseURL
	if baseURL == "" {
		baseURL = openAIDefaultBaseURL
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+path, bytes.NewReader(raw))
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
		return nil, fmt.Errorf("call %s: %w", path, err)
	}
	defer resp.Body.Close()
	payload, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read reply: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, overflowOr(&LLMError{Status: resp.StatusCode, Message: resp.Status})
	}
	return payload, nil
}

// CompactTranscript asks the Chat Completions compaction endpoint to compact
// the transcript itself: the transcript is sent as messages and the
// endpoint's text answer is the summary.
func (o *OpenAIChat) CompactTranscript(ctx context.Context, t history.ModelTranscript, caps Capabilities) (*LLMResponse, error) {
	messages, err := o.encodeCompactionInput(ctx, &t, caps)
	if err != nil {
		return nil, err
	}
	payload, err := o.postRaw(ctx, "/compactions", map[string]any{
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

// CompactTranscript asks the Responses compaction endpoint to compact the
// transcript: the transcript goes as the flat input list the Responses API
// uses, and the reply is read like any other Responses reply.
func (o *OpenAIResponses) CompactTranscript(ctx context.Context, t history.ModelTranscript, caps Capabilities) (*LLMResponse, error) {
	messages, err := o.encodeCompactionInput(ctx, &t, caps)
	if err != nil {
		return nil, err
	}
	payload, err := o.postRaw(ctx, "/responses/compact", map[string]any{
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
