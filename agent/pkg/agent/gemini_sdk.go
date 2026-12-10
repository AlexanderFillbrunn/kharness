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
	"fillbrunn.ai/kube-agent/proto/pkg/events"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

// GeminiSDK is an LLM backed by the official google.golang.org/genai SDK,
// speaking the generateContent API. Requests are rendered by the shared
// transcript encoder and cross into SDK types by JSON round-trip; replies are
// read through the SDK's own response type. The zero value is not usable;
// build one with NewGemini.
type GeminiSDK struct {
	Model string

	baseURL    string
	apiKey     string
	httpClient *http.Client
	media      common.MediaStore

	defaultCapabilities Capabilities
}

// DefaultCapabilities returns the client's wire-level capability defaults.
func (g *GeminiSDK) DefaultCapabilities() Capabilities { return g.defaultCapabilities }

// SetBaseURL points the client at a different API root.
func (g *GeminiSDK) SetBaseURL(url string) { g.baseURL = strings.TrimSuffix(url, "/") }

// SetHTTPClient supplies the HTTP client the SDK uses for requests.
func (g *GeminiSDK) SetHTTPClient(client *http.Client) { g.httpClient = client }

// SetCapabilities sets capability defaults of the client.
func (g *GeminiSDK) SetCapabilities(caps Capabilities) {
	g.defaultCapabilities = g.defaultCapabilities.Or(caps)
}

// SetTaskRole is a no-op: generateContent has no operator role, so task
// openings stay `user`, which every provider accepts.
func (g *GeminiSDK) SetTaskRole(string) {}

// SetAPI is a no-op: this provider speaks a single wire protocol.
func (g *GeminiSDK) SetAPI(API) {}

// NewGemini returns an SDK-based client for one model. The media store is
// required: every client is built for one run, and that run's session store
// is what the encoder resolves media references through.
func NewGemini(apiKey, model string, media common.MediaStore, opts ...LLMClientOption) *GeminiSDK {
	if media == nil {
		panic("NewGemini: a model client needs a media store")
	}
	llm := &GeminiSDK{
		Model:               model,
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
	httpOpts := genai.HTTPOptions{APIVersion: "v1beta"}
	if g.baseURL != "" {
		// No override: the SDK's own default endpoint applies.
		httpOpts.BaseURL = g.baseURL
	}
	return genai.NewClient(ctx, &genai.ClientConfig{
		APIKey:      g.apiKey,
		Backend:     genai.BackendGeminiAPI,
		HTTPClient:  httpClient,
		HTTPOptions: httpOpts,
	})
}

// StreamResponse asks the model for one response and streams its text to the
// tokSink as it arrives. The reply itself is returned whole.
func (g *GeminiSDK) StreamResponse(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions, tokSink common.Sink[Token]) (*LLMResponse, error) {
	client, contents, config, err := g.request(ctx, t, opts)
	if err != nil {
		return nil, err
	}

	reply := &LLMResponse{ModelID: g.Model}
	tokCounter := 0
	for chunk, err := range client.Models.GenerateContentStream(ctx, g.Model, contents, config) {
		if err != nil {
			return nil, overflowOr(geminiSDKError(err))
		}
		foldGeminiResponse(ctx, chunk, reply, tokSink, &tokCounter)
	}
	return reply, nil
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
	if len(resp.Candidates) == 0 {
		return nil, errors.New("gemini returned a response with no candidates")
	}
	reply := &LLMResponse{ModelID: g.Model}
	foldGeminiResponse(ctx, resp, reply, nil, nil)
	return reply, nil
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

// foldGeminiResponse folds one SDK response into the reply being assembled,
// streaming text parts to the sink where one is given. Gemini issues no
// message ID, so VendorID stays nil; the model version the provider reports is
// preferred over the one that was asked for.
func foldGeminiResponse(ctx context.Context, resp *genai.GenerateContentResponse, reply *LLMResponse, tokSink common.Sink[Token], tokCounter *int) {
	if resp.ModelVersion != "" {
		reply.ModelID = resp.ModelVersion
	}
	if usage := geminiTokenUsage(resp.UsageMetadata); usage != nil {
		reply.Usage = usage
	}
	if len(resp.Candidates) == 0 {
		return
	}
	candidate := resp.Candidates[0]
	if candidate.FinishReason != "" {
		reply.StopReason = string(candidate.FinishReason)
	}
	if candidate.Content == nil {
		return
	}
	for _, part := range candidate.Content.Parts {
		switch {
		case part.Text != "":
			reply.Content += part.Text
			if tokSink != nil {
				tokSink.Consume(ctx, Token{Content: part.Text, Seq: *tokCounter})
				*tokCounter++
			}
		case part.FunctionCall != nil:
			reply.ToolCalls = append(reply.ToolCalls, LLMToolCall{
				VendorID: part.FunctionCall.Name,
				ToolName: part.FunctionCall.Name,
				Args:     part.FunctionCall.Args,
			})
		}
	}
}

// geminiTokenUsage maps the SDK's usage metadata to the recorded usage.
func geminiTokenUsage(u *genai.GenerateContentResponseUsageMetadata) *events.TokenUsage {
	if u == nil {
		return nil
	}
	return &events.TokenUsage{
		Input:       int(u.PromptTokenCount),
		CachedInput: int(u.CachedContentTokenCount),
		Output:      int(u.CandidatesTokenCount),
	}
}
