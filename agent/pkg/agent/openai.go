package agent

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fmt"
	"io"
	"net/http"
	"strings"

	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

const (
	openAIDefaultBaseURL = "https://api.openai.com/v1"
	openAIDoneSentinel   = "[DONE]"
)

// OpenAI is an LLM backed by the OpenAI Chat Completions API. The zero value
// is not usable; build one with NewOpenAI.
type OpenAI struct {
	// Model is the model ID sent with every request. It may be changed between
	// requests to switch models mid-session, but changing it while a request
	// is in flight is a race. What a reply was produced by is read from the
	// provider's answer, not from here.
	Model string

	// BaseURL is the API root without a trailing slash, so an
	// OpenAI-compatible endpoint can be used in place of OpenAI's own.
	BaseURL string

	// api is the wire protocol this client speaks: Chat Completions by
	// default, the Responses API where WithAPI says so.
	api API

	apiKey string
	client *http.Client

	// noteRole carries synthesized notes. OpenAI offers `developer` and
	// `system`; compatible endpoints frequently reject `developer`.
	noteRole string

	// taskRole carries the opening message of a task-opened arc, which is not
	// the user speaking. `user` by default, which every provider accepts;
	// `developer` or `system` where the provider has an operator role.
	taskRole string

	// media is the session-scoped store the encoder resolves media
	// references through. Required: a client built without one cannot send a
	// transcript that carries a media part (the encoder falls back to text
	// placeholders only for a nil store, which a run never has).
	media common.MediaStore

	// defaultCapabilities is the wire-level capability defaults of this
	// client, layered under the model's declared ones on every run.
	defaultCapabilities Capabilities
}

// OpenAIOption configures an OpenAI client.
type OpenAIOption func(*OpenAI)

// WithBaseURL points the client at an OpenAI-compatible endpoint.
func WithBaseURL(url string) OpenAIOption {
	return func(o *OpenAI) { o.BaseURL = strings.TrimSuffix(url, "/") }
}

// WithAPI selects the wire protocol the client speaks: APIOpenAIChat (the
// default) or APIOpenAIResponses. An OpenAI-compatible endpoint that only
// serves one of them is pointed at it with this, not with the base URL alone.
func WithAPI(api API) OpenAIOption {
	return func(o *OpenAI) { o.api = api }
}

// WithHTTPClient supplies the client used for requests, which is where
// timeouts, retries and transport-level instrumentation belong.
func WithHTTPClient(client *http.Client) OpenAIOption {
	return func(o *OpenAI) { o.client = client }
}

// WithSystemNoteRole carries notes as `system` rather than `developer`, for
// endpoints that do not know the developer role.
func WithSystemNoteRole() OpenAIOption {
	return func(o *OpenAI) { o.noteRole = openAIRoleSystem }
}

// WithDefaultCapabilities sets capability defaults of the client for an
// endpoint that differs from the API's baseline — a local endpoint without
// the compaction endpoint, say. The model's declared capabilities override
// these per field.
func WithDefaultCapabilities(caps Capabilities) OpenAIOption {
	return func(o *OpenAI) { o.defaultCapabilities = o.defaultCapabilities.Or(caps) }
}

// DefaultCapabilities returns the client's wire-level capability defaults.
func (o *OpenAI) DefaultCapabilities() Capabilities { return o.defaultCapabilities }

// WithTaskRole carries the opening message of a task-opened arc under the
// named role rather than `user`, for providers with an operator role such as
// `developer`. The role must be one OpenAI accepts: user, developer or
// system; anything else is a programming error and panics here rather than a
// 400 at request time.
func WithTaskRole(role string) OpenAIOption {
	return func(o *OpenAI) {
		if err := validateOpenAIRole(role); err != nil {
			panic(err)
		}
		o.taskRole = role
	}
}

// validateOpenAIRole accepts the roles the Chat Completions API defines for
// messages in the array.
func validateOpenAIRole(role string) error {
	switch role {
	case openAIRoleUser, openAIRoleDeveloper, openAIRoleSystem:
		return nil
	}
	return fmt.Errorf("not an OpenAI message role: %q", role)
}

// NewOpenAILegacy returns a client for one model, the hand-rolled HTTP
// implementation kept while the SDK-based NewOpenAI proves itself. The media store is required:
// every client is built for one run, and that run's session store is what
// the encoder resolves media references through.
func NewOpenAILegacy(apiKey, model string, media common.MediaStore, opts ...OpenAIOption) *OpenAI {
	if media == nil {
		panic("NewOpenAILegacy: a model client needs a media store")
	}
	llm := &OpenAI{
		Model:    model,
		BaseURL:  openAIDefaultBaseURL,
		api:      APIOpenAIChat,
		apiKey:   apiKey,
		client:   http.DefaultClient,
		noteRole: openAIRoleDeveloper,
		taskRole: openAIRoleUser,
		media:    media,
		// The Chat Completions API accepts a tools array; every other
		// capability is left unset so the model's declaration decides.
		defaultCapabilities: Capabilities{Tools: new(true)},
	}
	for _, opt := range opts {
		opt(llm)
	}
	return llm
}

var _ LLM = (*OpenAI)(nil)

// openAIRequest is the body of a Chat Completions call. AdditionalTools is
// the native channel for activated deferred tools, sent where the model's
// capabilities name one instead of appending those tools to Tools.
type openAIRequest struct {
	Model           string               `json:"model"`
	Messages        []openAIMessage      `json:"messages"`
	Tools           []openAITool         `json:"tools,omitempty"`
	AdditionalTools []openAITool         `json:"additional_tools,omitempty"`
	Stream          bool                 `json:"stream,omitempty"`
	StreamOptions   *openAIStreamOptions `json:"stream_options,omitempty"`
}

// openAIStreamOptions asks for the usage chunk. A stream reports nothing about
// what it cost unless this is set, and it arrives as a final chunk carrying no
// choices.
type openAIStreamOptions struct {
	IncludeUsage bool `json:"include_usage"`
}

// isStream reports whether the request asks for a stream, so post can set the
// Accept header without knowing the body's concrete type.
func (r *openAIRequest) isStream() bool { return r.Stream }

// openAIUsage is what the provider says the exchange cost. Cached tokens are
// counted within PromptTokens rather than alongside it.
type openAIUsage struct {
	PromptTokens        int `json:"prompt_tokens"`
	CompletionTokens    int `json:"completion_tokens"`
	PromptTokensDetails struct {
		CachedTokens int `json:"cached_tokens"`
	} `json:"prompt_tokens_details"`
}

func (u *openAIUsage) tokenUsage() *events.TokenUsage {
	if u == nil {
		return nil
	}
	return &events.TokenUsage{
		Input:       u.PromptTokens,
		CachedInput: u.PromptTokensDetails.CachedTokens,
		Output:      u.CompletionTokens,
	}
}

// StreamResponse asks the model for one response and streams its text to
// the tokSink as it arrives. The reply itself is returned whole. The
// transcript is already projected; this client only encodes it.
func (o *OpenAI) StreamResponse(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions, tokSink common.Sink[Token]) (*LLMResponse, error) {
	return o.respond(ctx, t, opts, tokSink)
}

// Response asks the model for one response without streaming it.
func (o *OpenAI) Response(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) (*LLMResponse, error) {
	return o.respond(ctx, t, opts, nil)
}

// CompactTranscript asks the provider's compaction endpoint to compact the
// transcript itself, which is what the provider compaction method needs: the
// transcript is sent as messages and the endpoint's text answer is the
// summary. No tools are offered, no system prompt is prepended and nothing is
// streamed — the endpoint compacts, it is not asked to continue anything.
func (o *OpenAI) CompactTranscript(ctx context.Context, t history.ModelTranscript, caps Capabilities) (*LLMResponse, error) {
	enc := encoder{vendorIDs: vendorToolCallIDs(&t), noteRole: o.noteRole, taskRole: o.taskRole, media: o.media, caps: o.defaultCapabilities.Or(caps)}
	messages, err := enc.encodeTranscript(ctx, &t, "")
	if err != nil {
		return nil, fmt.Errorf("encode transcript: %w", err)
	}
	body := &openAIRequest{Model: o.Model, Messages: messages}
	response, err := o.post(ctx, "/compactions", body)
	if err != nil {
		return nil, overflowOr(err)
	}
	defer response.Close()
	completion, err := readCompletion(response)
	if err != nil {
		return nil, overflowOr(err)
	}
	return lengthStop(o.asResponse(completion), completion.finishReason)
}

// respond runs one exchange over an already-projected transcript. A nil
// tokSink means the response is not streamed.
func (o *OpenAI) respond(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions, tokSink common.Sink[Token]) (*LLMResponse, error) {
	if opts == nil {
		opts = &LLMOptions{}
	}

	if o.api == APIOpenAIResponses {
		return o.respondResponses(ctx, t, opts, tokSink)
	}

	body, err := o.buildRequest(ctx, t, opts, tokSink != nil)
	if err != nil {
		return nil, err
	}

	response, err := o.post(ctx, "/chat/completions", body)
	if err != nil {
		return nil, overflowOr(err)
	}
	defer response.Close()

	var completion *openAICompletion
	if tokSink != nil {
		completion, err = readStream(ctx, response, tokSink)
	} else {
		completion, err = readCompletion(response)
	}
	if err != nil {
		return nil, overflowOr(err)
	}

	return lengthStop(o.asResponse(completion), completion.finishReason)
}

// respondResponses runs one exchange over the Responses API: the projected
// transcript is encoded as Chat Completions messages first, then flattened
// into the input list of a /responses call.
func (o *OpenAI) respondResponses(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions, tokSink common.Sink[Token]) (*LLMResponse, error) {
	chatBody, err := o.buildRequest(ctx, t, opts, tokSink != nil)
	if err != nil {
		return nil, err
	}

	body := &openAIResponsesRequest{
		Model:  o.Model,
		Input:  responsesInput(chatBody.Messages),
		Tools:  chatBody.Tools,
		Stream: tokSink != nil,
	}
	if len(chatBody.AdditionalTools) > 0 {
		body.Tools = append(body.Tools, chatBody.AdditionalTools...)
	}

	response, err := o.post(ctx, "/responses", body)
	if err != nil {
		return nil, overflowOr(err)
	}
	defer response.Close()

	var completion *responsesCompletion
	if tokSink != nil {
		completion, err = readResponsesStream(ctx, response, tokSink)
	} else {
		completion, err = readResponsesReply(response)
	}
	if err != nil {
		return nil, overflowOr(err)
	}

	return o.asResponsesResponse(completion)
}

func (o *OpenAI) buildRequest(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions, stream bool) (*openAIRequest, error) {
	enc := encoder{vendorIDs: vendorToolCallIDs(t), noteRole: o.noteRole, taskRole: o.taskRole, media: o.media, caps: opts.Capabilities}
	messages, err := enc.encodeTranscript(ctx, t, opts.SystemPrompt)
	if err != nil {
		return nil, fmt.Errorf("encode transcript: %w", err)
	}

	request := &openAIRequest{
		Model:    o.Model,
		Messages: messages,
		Stream:   stream,
	}
	request.Tools, request.AdditionalTools = encodeTools(opts.Tools, opts.Capabilities)
	if stream {
		request.StreamOptions = &openAIStreamOptions{IncludeUsage: true}
	}
	return request, nil
}

// post sends the request and returns the response body, which the caller
// closes. An error status is drained here so that the caller only ever deals
// with a body it can parse.
func (o *OpenAI) post(ctx context.Context, path string, body any) (io.ReadCloser, error) {
	encoded, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("marshal request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, o.BaseURL+path, bytes.NewReader(encoded))
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+o.apiKey)
	if streamable, ok := body.(interface{ isStream() bool }); ok && streamable.isStream() {
		req.Header.Set("Accept", "text/event-stream")
	}

	resp, err := o.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("call OpenAI: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		return nil, openAIError(resp)
	}
	return resp.Body, nil
}

// openAIError turns an error response into a typed error carrying whatever
// the API said about it: the status, and the type, code and message of the
// error object where the body holds one.
func openAIError(resp *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<16))

	var payload struct {
		Error struct {
			Message string `json:"message"`
			Type    string `json:"type"`
			Code    string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &payload); err == nil && payload.Error.Message != "" {
		return &LLMError{
			Status:  resp.StatusCode,
			Type:    payload.Error.Type,
			Code:    payload.Error.Code,
			Message: payload.Error.Message,
		}
	}
	return &LLMError{Status: resp.StatusCode, Message: strings.TrimSpace(string(body))}
}

// contextOverflowMessages are the message patterns a provider uses where it
// sends no code: the complaint is in the text alone.
var contextOverflowMessages = []string{
	"context_length_exceeded",
	"context length",
	"prompt is too long",
	"too many tokens",
	"maximum context",
	"exceeds the model's maximum",
	"input is too long",
}

// asOverflow classifies a typed provider error as a context-budget rejection
// and returns it as a *ContextOverflowError. For OpenAI-shaped APIs that is an
// error carrying the `context_length_exceeded` code, a 413 where a gateway
// uses one, a message pattern where no code exists, or an error object inside
// an otherwise-200 stream — never the status alone.
func asOverflow(err error) *ContextOverflowError {
	var lerr *LLMError
	if !errors.As(err, &lerr) {
		return nil
	}
	if lerr.Code == "context_length_exceeded" || lerr.Status == http.StatusRequestEntityTooLarge {
		return &ContextOverflowError{LLMError: *lerr}
	}
	message := strings.ToLower(lerr.Message)
	for _, pattern := range contextOverflowMessages {
		if strings.Contains(message, pattern) {
			return &ContextOverflowError{LLMError: *lerr}
		}
	}
	return nil
}

// overflowOr returns err as a *ContextOverflowError where it classifies as
// one, and unchanged otherwise, so a rejection over budget always crosses the
// boundary typed and every other error keeps its own type.
func overflowOr(err error) error {
	if overflow := asOverflow(err); overflow != nil {
		return overflow
	}
	return err
}

// lengthStop classifies a finished completion: a final `length` stop may
// signal the context budget, an output-limit stop such as `max_tokens` never
// does. The partial reply travels with the error, so the caller records what
// the model did say.
func lengthStop(reply *LLMResponse, finishReason string) (*LLMResponse, error) {
	if finishReason == "length" {
		return reply, &ContextOverflowError{StopReason: finishReason}
	}
	return reply, nil
}

// openAICompletion is one response, however it arrived: the streamed and
// non-streamed readers both produce this.
type openAICompletion struct {
	// vendorID is the provider's own identifier for the message.
	vendorID string

	model        string
	content      string
	toolCalls    []openAIToolCall
	finishReason string

	// usage is nil where the provider reported none, which an
	// OpenAI-compatible endpoint that ignores stream_options will do.
	usage *openAIUsage
}

// readCompletion reads a non-streamed response.
func readCompletion(body io.Reader) (*openAICompletion, error) {
	var payload struct {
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
	if err := json.NewDecoder(body).Decode(&payload); err != nil {
		return nil, fmt.Errorf("decode completion: %w", err)
	}
	if len(payload.Choices) == 0 {
		return nil, errors.New("openai returned a completion with no choices")
	}

	choice := payload.Choices[0]
	return &openAICompletion{
		vendorID:     payload.ID,
		model:        payload.Model,
		content:      choice.Message.Content,
		toolCalls:    choice.Message.ToolCalls,
		finishReason: choice.FinishReason,
		usage:        payload.Usage,
	}, nil
}

// openAIChunk is one server-sent event of a streamed completion.
type openAIChunk struct {
	ID      string `json:"id"`
	Model   string `json:"model"`
	Choices []struct {
		Delta struct {
			Content   string                `json:"content"`
			ToolCalls []openAIToolCallDelta `json:"tool_calls"`
		} `json:"delta"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Usage *openAIUsage `json:"usage"`
	Error *struct {
		Message string `json:"message"`
		Type    string `json:"type"`
		Code    string `json:"code"`
	} `json:"error"`
}

// openAIToolCallDelta is a fragment of one tool call. Index identifies the
// call within the message and is the only field every fragment carries.
type openAIToolCallDelta struct {
	Index    int    `json:"index"`
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

// readStream consumes the SSE stream, handing each text fragment to tokSink as
// it arrives and assembling the completion behind it.
func readStream(ctx context.Context, body io.Reader, tokSink common.Sink[Token]) (*openAICompletion, error) {
	completion := &openAICompletion{}
	// Calls are keyed by their index rather than appended, because fragments
	// of two parallel calls interleave.
	calls := map[int]*openAIToolCall{}
	var order []int

	tokCounter := 0
	sink := common.SinkFromFunc(func(ctx context.Context, ss ...string) {
		for _, s := range ss {
			tokSink.Consume(ctx, Token{
				Content: s,
				Seq:     tokCounter,
			})
			tokCounter += 1
		}
	})

	reader := bufio.NewReader(body)
	for {
		line, err := reader.ReadString('\n')
		if data, ok := sseData(line); ok {
			if data == openAIDoneSentinel {
				break
			}
			var chunk openAIChunk
			if err := json.Unmarshal([]byte(data), &chunk); err != nil {
				return nil, fmt.Errorf("decode stream chunk: %w", err)
			}
			if chunk.Error != nil {
				// An error object inside an otherwise-200 stream: the status
				// says nothing, so the typed fields carry the complaint.
				return nil, &LLMError{Status: http.StatusOK, Type: chunk.Error.Type, Code: chunk.Error.Code, Message: chunk.Error.Message}
			}
			if err := applyChunk(ctx, completion, calls, &order, chunk, sink); err != nil {
				return nil, err
			}
		}

		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, fmt.Errorf("read stream: %w", err)
		}
	}

	for _, index := range order {
		completion.toolCalls = append(completion.toolCalls, *calls[index])
	}
	return completion, nil
}

// sseData returns the payload of a `data:` line. Every other line of the
// protocol, including the blank line that ends an event, carries nothing this
// needs.
func sseData(line string) (string, bool) {
	trimmed := strings.TrimRight(line, "\r\n")
	if !strings.HasPrefix(trimmed, "data:") {
		return "", false
	}
	return strings.TrimSpace(strings.TrimPrefix(trimmed, "data:")), true
}

// applyChunk folds one chunk into the completion being assembled.
func applyChunk(ctx context.Context, completion *openAICompletion, calls map[int]*openAIToolCall, order *[]int, chunk openAIChunk, tokSink common.Sink[string]) error {
	if chunk.ID != "" {
		completion.vendorID = chunk.ID
	}
	if chunk.Model != "" {
		completion.model = chunk.Model
	}
	if chunk.Usage != nil {
		completion.usage = chunk.Usage
	}
	if len(chunk.Choices) == 0 {
		// The usage chunk carries no choice.
		return nil
	}

	choice := chunk.Choices[0]
	if choice.FinishReason != "" {
		completion.finishReason = choice.FinishReason
	}
	if choice.Delta.Content != "" {
		completion.content += choice.Delta.Content
		tokSink.Consume(ctx, choice.Delta.Content)
	}

	for _, delta := range choice.Delta.ToolCalls {
		call, ok := calls[delta.Index]
		if !ok {
			call = &openAIToolCall{Type: "function"}
			calls[delta.Index] = call
			*order = append(*order, delta.Index)
		}
		if delta.ID != "" {
			call.ID = delta.ID
		}
		if delta.Type != "" {
			call.Type = delta.Type
		}
		if delta.Function.Name != "" {
			call.Function.Name = delta.Function.Name
		}
		call.Function.Arguments += delta.Function.Arguments
	}
	return nil
}

// asResponse turns a completion into the reply the agent records. The model
// the provider reports is preferred over the one that was asked for, so the
// log names the model that ran rather than an alias.
func (o *OpenAI) asResponse(completion *openAICompletion) *LLMResponse {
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
	return response
}

// decodeArguments parses the arguments the model produced. Malformed JSON is
// kept verbatim, so the model is told about the call it made and can correct
// itself.
func decodeArguments(raw string) any {
	if strings.TrimSpace(raw) == "" {
		return map[string]any{}
	}
	var args any
	if err := json.Unmarshal([]byte(raw), &args); err != nil {
		return raw
	}
	return args
}
