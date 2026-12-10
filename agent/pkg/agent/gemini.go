package agent

import (
	"bufio"
	"bytes"
	"context"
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

const geminiDefaultBaseURL = "https://generativelanguage.googleapis.com/v1beta"

// Gemini is an LLM backed by the Gemini generateContent API. The zero value is
// not usable; build one with NewGemini.
type Gemini struct {
	Model   string
	BaseURL string

	apiKey string
	client *http.Client
	media  common.MediaStore

	defaultCapabilities Capabilities
}

// GeminiOption configures a Gemini client.
type GeminiOption func(*Gemini)

// WithGeminiBaseURL points the client at a different API root.
func WithGeminiBaseURL(url string) GeminiOption {
	return func(g *Gemini) { g.BaseURL = strings.TrimSuffix(url, "/") }
}

// WithGeminiHTTPClient supplies the HTTP client used for requests.
func WithGeminiHTTPClient(client *http.Client) GeminiOption {
	return func(g *Gemini) { g.client = client }
}

// WithGeminiCapabilities sets capability defaults of the client for an
// endpoint that differs from the API's baseline. The model's declared
// capabilities override these per field.
func WithGeminiCapabilities(caps Capabilities) GeminiOption {
	return func(g *Gemini) { g.defaultCapabilities = g.defaultCapabilities.Or(caps) }
}

// DefaultCapabilities returns the client's wire-level capability defaults.
func (g *Gemini) DefaultCapabilities() Capabilities { return g.defaultCapabilities }

// NewGemini returns a client for one model. The media store is required:
// every client is built for one run, and that run's session store is what the
// encoder resolves media references through.
func NewGemini(apiKey, model string, media common.MediaStore, opts ...GeminiOption) *Gemini {
	if media == nil {
		panic("NewGemini: a model client needs a media store")
	}
	llm := &Gemini{
		Model:    model,
		BaseURL:  geminiDefaultBaseURL,
		apiKey:   apiKey,
		client:   http.DefaultClient,
		media:    media,
		// The generateContent API accepts function declarations and inline
		// media; every other capability is left unset so the model's
		// declaration decides.
		defaultCapabilities: Capabilities{Tools: new(true), Media: new(true)},
	}
	for _, opt := range opts {
		opt(llm)
	}
	return llm
}

var _ LLM = (*Gemini)(nil)

// geminiRequest is the body of a generateContent call.
type geminiRequest struct {
	Contents           []geminiContent         `json:"contents"`
	SystemInstruction  *geminiSystemInstruction `json:"systemInstruction,omitempty"`
	Tools              []geminiTools           `json:"tools,omitempty"`
}

// geminiUsage is what the provider says the exchange cost.
type geminiUsage struct {
	PromptTokenCount         int `json:"promptTokenCount"`
	CachedContentTokenCount  int `json:"cachedContentTokenCount"`
	CandidatesTokenCount     int `json:"candidatesTokenCount"`
}

func (u *geminiUsage) tokenUsage() *events.TokenUsage {
	if u == nil {
		return nil
	}
	return &events.TokenUsage{
		Input:       u.PromptTokenCount,
		CachedInput: u.CachedContentTokenCount,
		Output:      u.CandidatesTokenCount,
	}
}

// StreamResponse asks the model for one response and streams its text to the
// tokSink as it arrives. The reply itself is returned whole.
func (g *Gemini) StreamResponse(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions, tokSink common.Sink[Token]) (*LLMResponse, error) {
	return g.respond(ctx, t, opts, tokSink)
}

// Response asks the model for one response without streaming it.
func (g *Gemini) Response(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) (*LLMResponse, error) {
	return g.respond(ctx, t, opts, nil)
}

func (g *Gemini) respond(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions, tokSink common.Sink[Token]) (*LLMResponse, error) {
	if opts == nil {
		opts = &LLMOptions{}
	}

	enc := geminiEncoder{callNames: geminiCallNames(t), media: g.media, caps: opts.Capabilities}
	system, contents, err := enc.encodeTranscript(ctx, t, opts.SystemPrompt)
	if err != nil {
		return nil, fmt.Errorf("encode transcript: %w", err)
	}

	body := &geminiRequest{Contents: contents, SystemInstruction: system}
	if opts.Tools != nil {
		body.Tools = encodeGeminiTools(opts.Tools)
	}

	method := "generateContent"
	if tokSink != nil {
		method = "streamGenerateContent?alt=sse"
	}
	response, err := g.post(ctx, method, body)
	if err != nil {
		return nil, overflowOr(err)
	}
	defer response.Close()

	var completion *geminiCompletion
	if tokSink != nil {
		completion, err = g.readStream(ctx, response, tokSink)
	} else {
		completion, err = readGeminiCompletion(response)
	}
	if err != nil {
		return nil, overflowOr(err)
	}
	return g.asResponse(completion), nil
}

func (g *Gemini) post(ctx context.Context, method string, body *geminiRequest) (io.ReadCloser, error) {
	encoded, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("marshal request: %w", err)
	}

	url := fmt.Sprintf("%s/models/%s:%s", g.BaseURL, g.Model, method)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(encoded))
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-goog-api-key", g.apiKey)
	if strings.HasPrefix(method, "streamGenerateContent") {
		req.Header.Set("Accept", "text/event-stream")
	}

	resp, err := g.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("call Gemini: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		return nil, geminiError(resp)
	}
	return resp.Body, nil
}

// geminiError turns an error response into a typed error carrying whatever the
// API said about it.
func geminiError(resp *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<16))

	var payload struct {
		Error struct {
			Code    int    `json:"code"`
			Status  string `json:"status"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &payload); err == nil && payload.Error.Message != "" {
		return &LLMError{
			Status:  resp.StatusCode,
			Type:    payload.Error.Status,
			Code:    fmt.Sprintf("%d", payload.Error.Code),
			Message: payload.Error.Message,
		}
	}
	return &LLMError{Status: resp.StatusCode, Message: strings.TrimSpace(string(body))}
}

// geminiCompletion is one response, however it arrived.
type geminiCompletion struct {
	model      string
	content    string
	toolCalls  []LLMToolCall
	finishReason string
	usage      *geminiUsage
}

// geminiResponse is the body of a generateContent call, streamed or not: a
// stream sends one partial response per SSE data line.
type geminiResponse struct {
	Candidates []struct {
		Content      geminiContent `json:"content"`
		FinishReason string        `json:"finishReason"`
	} `json:"candidates"`
	UsageMetadata *geminiUsage `json:"usageMetadata"`
	ModelVersion  string       `json:"modelVersion"`
	Error         *struct {
		Code    int    `json:"code"`
		Status  string `json:"status"`
		Message string `json:"message"`
	} `json:"error"`
}

// readGeminiCompletion reads a non-streamed response.
func readGeminiCompletion(body io.Reader) (*geminiCompletion, error) {
	var payload geminiResponse
	if err := json.NewDecoder(body).Decode(&payload); err != nil {
		return nil, fmt.Errorf("decode response: %w", err)
	}
	if payload.Error != nil {
		return nil, &LLMError{Status: http.StatusOK, Type: payload.Error.Status, Code: fmt.Sprintf("%d", payload.Error.Code), Message: payload.Error.Message}
	}
	if len(payload.Candidates) == 0 {
		return nil, errors.New("gemini returned a response with no candidates")
	}
	return completionFromGemini(payload), nil
}

func completionFromGemini(payload geminiResponse) *geminiCompletion {
	c := &geminiCompletion{model: payload.ModelVersion, usage: payload.UsageMetadata}
	candidate := payload.Candidates[0]
	c.finishReason = candidate.FinishReason
	for _, part := range candidate.Content.Parts {
		switch {
		case part.Text != "":
			c.content += part.Text
		case part.FunctionCall != nil:
			c.toolCalls = append(c.toolCalls, LLMToolCall{
				VendorID: part.FunctionCall.Name,
				ToolName: part.FunctionCall.Name,
				Args:     part.FunctionCall.Args,
			})
		}
	}
	return c
}

// readStream consumes the SSE stream of a streamGenerateContent call, handing
// each text fragment to tokSink as it arrives and assembling the completion
// behind it.
func (g *Gemini) readStream(ctx context.Context, body io.Reader, tokSink common.Sink[Token]) (*geminiCompletion, error) {
	completion := &geminiCompletion{}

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
			var chunk geminiResponse
			if err := json.Unmarshal([]byte(data), &chunk); err != nil {
				return nil, fmt.Errorf("decode stream chunk: %w", err)
			}
			if chunk.Error != nil {
				return nil, &LLMError{Status: http.StatusOK, Type: chunk.Error.Status, Code: fmt.Sprintf("%d", chunk.Error.Code), Message: chunk.Error.Message}
			}
			applyGeminiChunk(ctx, completion, chunk, sink)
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

func applyGeminiChunk(ctx context.Context, completion *geminiCompletion, chunk geminiResponse, tokSink common.Sink[string]) {
	if chunk.ModelVersion != "" {
		completion.model = chunk.ModelVersion
	}
	if chunk.UsageMetadata != nil {
		completion.usage = chunk.UsageMetadata
	}
	if len(chunk.Candidates) == 0 {
		return
	}
	candidate := chunk.Candidates[0]
	if candidate.FinishReason != "" {
		completion.finishReason = candidate.FinishReason
	}
	for _, part := range candidate.Content.Parts {
		switch {
		case part.Text != "":
			completion.content += part.Text
			tokSink.Consume(ctx, part.Text)
		case part.FunctionCall != nil:
			completion.toolCalls = append(completion.toolCalls, LLMToolCall{
				VendorID: part.FunctionCall.Name,
				ToolName: part.FunctionCall.Name,
				Args:     part.FunctionCall.Args,
			})
		}
	}
}

// asResponse turns a completion into the reply the agent records. Gemini
// issues no message ID, so VendorID stays nil; the model version the provider
// reports is preferred over the one that was asked for.
func (g *Gemini) asResponse(completion *geminiCompletion) *LLMResponse {
	response := &LLMResponse{
		ModelID:    completion.model,
		Content:    completion.content,
		Usage:      completion.usage.tokenUsage(),
		StopReason: completion.finishReason,
		ToolCalls:  completion.toolCalls,
	}
	if response.ModelID == "" {
		response.ModelID = g.Model
	}
	return response
}
