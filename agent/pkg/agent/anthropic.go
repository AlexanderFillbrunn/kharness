package agent

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

const (
	anthropicDefaultBaseURL  = "https://api.anthropic.com/v1"
	anthropicVersion         = "2023-06-01"
	anthropicDefaultMaxTokens = 8192
)

// Anthropic is an LLM backed by the Anthropic Messages API. The zero value is
// not usable; build one with NewAnthropic.
type Anthropic struct {
	Model   string
	BaseURL string

	apiKey    string
	client    *http.Client
	media     common.MediaStore
	maxTokens int

	defaultCapabilities Capabilities
}

// AnthropicOption configures an Anthropic client.
type AnthropicOption func(*Anthropic)

// WithAnthropicBaseURL points the client at a different Messages API root.
func WithAnthropicBaseURL(url string) AnthropicOption {
	return func(a *Anthropic) { a.BaseURL = strings.TrimSuffix(url, "/") }
}

// WithAnthropicHTTPClient supplies the HTTP client used for requests.
func WithAnthropicHTTPClient(client *http.Client) AnthropicOption {
	return func(a *Anthropic) { a.client = client }
}

// WithAnthropicMaxTokens sets the max_tokens every request carries, which the
// Messages API requires.
func WithAnthropicMaxTokens(n int) AnthropicOption {
	return func(a *Anthropic) { a.maxTokens = n }
}

// WithAnthropicCapabilities sets capability defaults of the client for an
// endpoint that differs from the API's baseline. The model's declared
// capabilities override these per field.
func WithAnthropicCapabilities(caps Capabilities) AnthropicOption {
	return func(a *Anthropic) { a.defaultCapabilities = a.defaultCapabilities.Or(caps) }
}

// DefaultCapabilities returns the client's wire-level capability defaults.
func (a *Anthropic) DefaultCapabilities() Capabilities { return a.defaultCapabilities }

// NewAnthropic returns a client for one model. The media store is required:
// every client is built for one run, and that run's session store is what the
// encoder resolves media references through.
func NewAnthropic(apiKey, model string, media common.MediaStore, opts ...AnthropicOption) *Anthropic {
	if media == nil {
		panic("NewAnthropic: a model client needs a media store")
	}
	llm := &Anthropic{
		Model:    model,
		BaseURL:  anthropicDefaultBaseURL,
		apiKey:   apiKey,
		client:   http.DefaultClient,
		media:    media,
		maxTokens: anthropicDefaultMaxTokens,
		// The Messages API accepts a tools array and image blocks; every
		// other capability is left unset so the model's declaration decides.
		defaultCapabilities: Capabilities{Tools: new(true), Media: new(true)},
	}
	for _, opt := range opts {
		opt(llm)
	}
	return llm
}

var _ LLM = (*Anthropic)(nil)

// anthropicRequest is the body of a Messages API call.
type anthropicRequest struct {
	Model     string             `json:"model"`
	MaxTokens int                `json:"max_tokens"`
	System    string             `json:"system,omitempty"`
	Messages  []anthropicMessage `json:"messages"`
	Tools     []anthropicTool    `json:"tools,omitempty"`
	Stream    bool               `json:"stream,omitempty"`
}

// anthropicUsage is what the provider says the exchange cost. Cache reads are
// counted within InputTokens rather than alongside it.
type anthropicUsage struct {
	InputTokens        int `json:"input_tokens"`
	OutputTokens       int `json:"output_tokens"`
	CacheReadInputTokens int `json:"cache_read_input_tokens"`
}

func (u *anthropicUsage) tokenUsage() *events.TokenUsage {
	if u == nil {
		return nil
	}
	return &events.TokenUsage{
		Input:       u.InputTokens,
		CachedInput: u.CacheReadInputTokens,
		Output:      u.OutputTokens,
	}
}

// StreamResponse asks the model for one response and streams its text to the
// tokSink as it arrives. The reply itself is returned whole.
func (a *Anthropic) StreamResponse(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions, tokSink common.Sink[Token]) (*LLMResponse, error) {
	return a.respond(ctx, t, opts, tokSink)
}

// Response asks the model for one response without streaming it.
func (a *Anthropic) Response(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) (*LLMResponse, error) {
	return a.respond(ctx, t, opts, nil)
}

func (a *Anthropic) respond(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions, tokSink common.Sink[Token]) (*LLMResponse, error) {
	if opts == nil {
		opts = &LLMOptions{}
	}

	enc := anthropicEncoder{vendorIDs: vendorToolCallIDs(t), media: a.media, caps: opts.Capabilities}
	system, messages, err := enc.encodeTranscript(ctx, t, opts.SystemPrompt)
	if err != nil {
		return nil, fmt.Errorf("encode transcript: %w", err)
	}

	body := &anthropicRequest{
		Model:     a.Model,
		MaxTokens: a.maxTokens,
		System:    system,
		Messages:  messages,
		Stream:    tokSink != nil,
	}
	if opts.Tools != nil {
		body.Tools = encodeAnthropicTools(opts.Tools)
	}

	response, err := a.post(ctx, "/messages", body)
	if err != nil {
		return nil, overflowOr(err)
	}
	defer response.Close()

	var completion *anthropicCompletion
	if tokSink != nil {
		completion, err = a.readStream(ctx, response, tokSink)
	} else {
		completion, err = readAnthropicCompletion(response)
	}
	if err != nil {
		return nil, overflowOr(err)
	}
	return a.asResponse(completion), nil
}

func (a *Anthropic) post(ctx context.Context, path string, body *anthropicRequest) (io.ReadCloser, error) {
	encoded, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("marshal request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.BaseURL+path, bytes.NewReader(encoded))
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-api-key", a.apiKey)
	req.Header.Set("anthropic-version", anthropicVersion)
	if body.Stream {
		req.Header.Set("Accept", "text/event-stream")
	}

	resp, err := a.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("call Anthropic: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		return nil, anthropicError(resp)
	}
	return resp.Body, nil
}

// anthropicError turns an error response into a typed error carrying whatever
// the API said about it.
func anthropicError(resp *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<16))

	var payload struct {
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &payload); err == nil && payload.Error.Message != "" {
		return &LLMError{
			Status:  resp.StatusCode,
			Type:    payload.Error.Type,
			Message: payload.Error.Message,
		}
	}
	return &LLMError{Status: resp.StatusCode, Message: strings.TrimSpace(string(body))}
}

// anthropicCompletion is one response, however it arrived.
type anthropicCompletion struct {
	vendorID     string
	model        string
	content      string
	toolCalls    []anthropicToolCall
	stopReason   string
	usage        *anthropicUsage
}

type anthropicToolCall struct {
	ID    string
	Name  string
	Input any
}

// anthropicResponse is the non-streamed body of a Messages API call.
type anthropicResponse struct {
	ID         string           `json:"id"`
	Model      string           `json:"model"`
	Content    []anthropicBlock `json:"content"`
	StopReason string           `json:"stop_reason"`
	Usage      *anthropicUsage  `json:"usage"`
}

// readAnthropicCompletion reads a non-streamed response.
func readAnthropicCompletion(body io.Reader) (*anthropicCompletion, error) {
	var payload anthropicResponse
	if err := json.NewDecoder(body).Decode(&payload); err != nil {
		return nil, fmt.Errorf("decode response: %w", err)
	}
	return completionFromBlocks(payload.ID, payload.Model, payload.Content, payload.StopReason, payload.Usage), nil
}

func completionFromBlocks(id, model string, blocks []anthropicBlock, stopReason string, usage *anthropicUsage) *anthropicCompletion {
	c := &anthropicCompletion{vendorID: id, model: model, stopReason: stopReason, usage: usage}
	for _, block := range blocks {
		switch block.Type {
		case "text":
			c.content += block.Text
		case "tool_use":
			c.toolCalls = append(c.toolCalls, anthropicToolCall{ID: block.ID, Name: block.Name, Input: block.Input})
		}
	}
	return c
}

// anthropicEvent is one server-sent event of a streamed response.
type anthropicEvent struct {
	Type         string `json:"type"`
	Message      *anthropicResponse `json:"message"`
	Index        int    `json:"index"`
	ContentBlock *anthropicBlock    `json:"content_block"`
	Delta        *anthropicDelta   `json:"delta"`
	Usage        *anthropicUsage   `json:"usage"`
	Error        *struct {
		Type    string `json:"type"`
		Message string `json:"message"`
	} `json:"error"`
}

type anthropicDelta struct {
	Type        string `json:"type"` // text_delta, input_json_delta, stop_reason
	Text        string `json:"text"`
	PartialJSON string `json:"partial_json"`
	StopReason  string `json:"stop_reason"`
}

// readStream consumes the SSE stream, handing each text fragment to tokSink as
// it arrives and assembling the completion behind it.
func (a *Anthropic) readStream(ctx context.Context, body io.Reader, tokSink common.Sink[Token]) (*anthropicCompletion, error) {
	completion := &anthropicCompletion{}
	calls := map[int]*anthropicToolCall{}
	var order []int
	partialJSON := map[int]*strings.Builder{}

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
			var event anthropicEvent
			if err := json.Unmarshal([]byte(data), &event); err != nil {
				return nil, fmt.Errorf("decode stream event: %w", err)
			}
			if event.Error != nil {
				return nil, &LLMError{Status: http.StatusOK, Type: event.Error.Type, Message: event.Error.Message}
			}
			if err := applyAnthropicEvent(ctx, completion, calls, partialJSON, &order, event, sink); err != nil {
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
		call := calls[index]
		if b, ok := partialJSON[index]; ok {
			call.Input = decodeArguments(b.String())
		}
		completion.toolCalls = append(completion.toolCalls, *call)
	}
	return completion, nil
}

func applyAnthropicEvent(ctx context.Context, completion *anthropicCompletion, calls map[int]*anthropicToolCall, partialJSON map[int]*strings.Builder, order *[]int, event anthropicEvent, tokSink common.Sink[string]) error {
	switch event.Type {
	case "message_start":
		if event.Message != nil {
			completion.vendorID = event.Message.ID
			completion.model = event.Message.Model
			completion.usage = event.Message.Usage
		}
	case "content_block_start":
		if event.ContentBlock != nil && event.ContentBlock.Type == "tool_use" {
			calls[event.Index] = &anthropicToolCall{ID: event.ContentBlock.ID, Name: event.ContentBlock.Name}
			partialJSON[event.Index] = &strings.Builder{}
			*order = append(*order, event.Index)
		}
	case "content_block_delta":
		if event.Delta == nil {
			return nil
		}
		switch event.Delta.Type {
		case "text_delta":
			completion.content += event.Delta.Text
			tokSink.Consume(ctx, event.Delta.Text)
		case "input_json_delta":
			if b, ok := partialJSON[event.Index]; ok {
				b.WriteString(event.Delta.PartialJSON)
			}
		}
	case "message_delta":
		if event.Delta != nil && event.Delta.StopReason != "" {
			completion.stopReason = event.Delta.StopReason
		}
		if event.Usage != nil {
			if completion.usage == nil {
				completion.usage = &anthropicUsage{}
			}
			completion.usage.OutputTokens = event.Usage.OutputTokens
		}
	}
	return nil
}

// asResponse turns a completion into the reply the agent records.
func (a *Anthropic) asResponse(completion *anthropicCompletion) *LLMResponse {
	response := &LLMResponse{
		ModelID:    completion.model,
		Content:    completion.content,
		Usage:      completion.usage.tokenUsage(),
		StopReason: completion.stopReason,
	}
	if response.ModelID == "" {
		response.ModelID = a.Model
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

// anthropicCallID derives an identifier for a tool call the projection
// synthesized, which never had a provider ID.
func anthropicCallID(logID string) string {
	sum := sha256.Sum256([]byte(logID))
	return "toolu_" + hex.EncodeToString(sum[:])[:24]
}
