package agent

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"google.golang.org/genai"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

const geminiDefaultBaseURL = "https://generativelanguage.googleapis.com/v1beta"

// GeminiSDK is an LLM backed by the official google.golang.org/genai SDK,
// speaking the generateContent API. The transcript encoder is shared with the
// package's wire structs; SDK values cross the boundary by JSON round-trip, so
// only the transport differs. The zero value is not usable; build one with
// NewGemini.
type GeminiSDK struct {
	Model string

	baseURL    string
	apiKey     string
	httpClient *http.Client
	media      common.MediaStore

	defaultCapabilities Capabilities
}

// GeminiOption configures a Gemini client.
type GeminiOption func(*GeminiSDK)

// WithGeminiBaseURL points the client at a different API root.
func WithGeminiBaseURL(url string) GeminiOption {
	return func(g *GeminiSDK) { g.baseURL = strings.TrimSuffix(url, "/") }
}

// WithGeminiHTTPClient supplies the HTTP client the SDK uses for requests.
func WithGeminiHTTPClient(client *http.Client) GeminiOption {
	return func(g *GeminiSDK) { g.httpClient = client }
}

// WithGeminiCapabilities sets capability defaults of the client for an
// endpoint that differs from the API's baseline. The model's declared
// capabilities override these per field.
func WithGeminiCapabilities(caps Capabilities) GeminiOption {
	return func(g *GeminiSDK) { g.defaultCapabilities = g.defaultCapabilities.Or(caps) }
}

// DefaultCapabilities returns the client's wire-level capability defaults.
func (g *GeminiSDK) DefaultCapabilities() Capabilities { return g.defaultCapabilities }

// NewGemini returns an SDK-based client for one model. The media store is
// required: every client is built for one run, and that run's session store
// is what the encoder resolves media references through.
func NewGemini(apiKey, model string, media common.MediaStore, opts ...GeminiOption) *GeminiSDK {
	if media == nil {
		panic("NewGemini: a model client needs a media store")
	}
	llm := &GeminiSDK{
		Model:               model,
		baseURL:             geminiDefaultBaseURL,
		apiKey:              apiKey,
		httpClient:          http.DefaultClient,
		media:               media,
		defaultCapabilities: Capabilities{Tools: new(true), Media: new(true)},
	}
	for _, opt := range opts {
		opt(llm)
	}
	return llm
}

var _ LLM = (*GeminiSDK)(nil)

// client builds the SDK client for one call, so the call's context governs
// client construction and the endpoint stays per-instance.
func (g *GeminiSDK) client(ctx context.Context) (*genai.Client, error) {
	httpClient := g.httpClient
	if httpClient == nil {
		httpClient = http.DefaultClient
	}
	return genai.NewClient(ctx, &genai.ClientConfig{
		APIKey:     g.apiKey,
		Backend:    genai.BackendGeminiAPI,
		HTTPClient: httpClient,
		HTTPOptions: genai.HTTPOptions{
			BaseURL:    g.baseURL,
			APIVersion: "v1beta",
		},
	})
}

// StreamResponse asks the model for one response and streams its text to the
// tokSink as it arrives. The reply itself is returned whole.
func (g *GeminiSDK) StreamResponse(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions, tokSink common.Sink[Token]) (*LLMResponse, error) {
	client, contents, config, err := g.request(ctx, t, opts)
	if err != nil {
		return nil, err
	}

	completion := &geminiCompletion{}
	tokCounter := 0
	sink := common.SinkFromFunc(func(ctx context.Context, ss ...string) {
		for _, s := range ss {
			tokSink.Consume(ctx, Token{Content: s, Seq: tokCounter})
			tokCounter++
		}
	})
	for chunk, err := range client.Models.GenerateContentStream(ctx, g.Model, contents, config) {
		if err != nil {
			return nil, overflowOr(geminiSDKError(err))
		}
		payload, cerr := jsonConvert[geminiResponse](chunk)
		if cerr != nil {
			return nil, cerr
		}
		if payload.Error != nil {
			return nil, overflowOr(&LLMError{Status: http.StatusOK, Type: payload.Error.Status, Code: strconv.Itoa(payload.Error.Code), Message: payload.Error.Message})
		}
		applyGeminiChunk(ctx, completion, payload, sink)
	}
	return geminiAsResponse(g.Model, completion), nil
}

// Response asks the model for one response without streaming it.
func (g *GeminiSDK) Response(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) (*LLMResponse, error) {
	client, contents, config, err := g.request(ctx, t, opts)
	if err != nil {
		return nil, err
	}
	resp, err := client.Models.GenerateContent(ctx, g.Model, contents, config)
	if err != nil {
		return nil, overflowOr(geminiSDKError(err))
	}
	payload, err := jsonConvert[geminiResponse](resp)
	if err != nil {
		return nil, err
	}
	if payload.Error != nil {
		return nil, overflowOr(&LLMError{Status: http.StatusOK, Type: payload.Error.Status, Code: strconv.Itoa(payload.Error.Code), Message: payload.Error.Message})
	}
	if len(payload.Candidates) == 0 {
		return nil, errors.New("gemini returned a response with no candidates")
	}
	return geminiAsResponse(g.Model, completionFromGemini(payload)), nil
}

// request renders the transcript with the shared encoder into SDK contents
// and config.
func (g *GeminiSDK) request(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions) (*genai.Client, []*genai.Content, *genai.GenerateContentConfig, error) {
	if opts == nil {
		opts = &LLMOptions{}
	}
	enc := geminiEncoder{callNames: geminiCallNames(t), media: g.media, caps: opts.Capabilities}
	system, contents, err := enc.encodeTranscript(ctx, t, opts.SystemPrompt)
	if err != nil {
		return nil, nil, nil, err
	}

	sdkContents := make([]*genai.Content, 0, len(contents))
	for _, c := range contents {
		converted, cerr := jsonConvert[*genai.Content](c)
		if cerr != nil {
			return nil, nil, nil, cerr
		}
		sdkContents = append(sdkContents, converted)
	}

	config := &genai.GenerateContentConfig{}
	if system != nil {
		converted, cerr := jsonConvert[*genai.Content](map[string]any{
			"parts": []any{map[string]any{"text": system.Parts[0].Text}},
		})
		if cerr != nil {
			return nil, nil, nil, cerr
		}
		config.SystemInstruction = converted
	}
	if opts.Tools != nil {
		tools := encodeGeminiTools(opts.Tools)
		converted, cerr := jsonConvert[[]*genai.Tool](tools)
		if cerr != nil {
			return nil, nil, nil, cerr
		}
		config.Tools = converted
	}

	client, err := g.client(ctx)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("build genai client: %w", err)
	}
	return client, sdkContents, config, nil
}

// geminiSDKError maps a genai error into the typed LLMError.
func geminiSDKError(err error) error {
	var apiErr *genai.APIError
	if errors.As(err, &apiErr) {
		return &LLMError{
			Status:  apiErr.Code,
			Type:    apiErr.Status,
			Code:    strconv.Itoa(apiErr.Code),
			Message: apiErr.Message,
		}
	}
	return &LLMError{Message: err.Error()}
}

// geminiAsResponse turns a completion into the reply the agent records. Gemini
// issues no message ID, so VendorID stays nil; the model version the provider
// reports is preferred over the one that was asked for.
func geminiAsResponse(model string, completion *geminiCompletion) *LLMResponse {
	response := &LLMResponse{
		ModelID:    completion.model,
		Content:    completion.content,
		Usage:      completion.usage.tokenUsage(),
		StopReason: completion.finishReason,
		ToolCalls:  completion.toolCalls,
	}
	if response.ModelID == "" {
		response.ModelID = model
	}
	return response
}
