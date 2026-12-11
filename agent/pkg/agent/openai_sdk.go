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

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
)

// This file holds what the two OpenAI implementations share without sharing a
// struct: the SDK client construction, the one raw POST the compaction
// endpoints need, the error mapping, and the JSON round-trip into SDK parameter
// types. OpenAIChat lives in openai_chat.go and OpenAIResponses in
// openai_responses.go; each is usable completely on its own.

// openAIConn is the transport state one client carries: the endpoint, the
// credential and the SDK client built from them.
type openAIConn struct {
	baseURL    string
	baseURLSet bool
	apiKey     string
	httpClient *http.Client
	client     openai.Client
}

func newOpenAIConn(apiKey string, httpClient *http.Client) *openAIConn {
	return &openAIConn{apiKey: apiKey, httpClient: httpClient}
}

// setBaseURL records an endpoint override; without one the SDK's own default
// endpoint applies.
func (c *openAIConn) setBaseURL(url string) {
	c.baseURL = strings.TrimSuffix(url, "/")
	c.baseURLSet = true
}

// build constructs the SDK client after all options were applied. The SDK's
// own retries are off: a retried tool-calling request is not the same request,
// and retry policy belongs to the agent, not the transport.
func (c *openAIConn) build() {
	clientOpts := []option.RequestOption{
		option.WithAPIKey(c.apiKey),
		option.WithHTTPClient(c.httpClient),
		option.WithMaxRetries(0),
	}
	if c.baseURLSet {
		clientOpts = append(clientOpts, option.WithBaseURL(c.baseURL))
	}
	c.client = openai.NewClient(clientOpts...)
}

// postRaw issues one raw POST against the API root. The compaction endpoints
// are not in the SDK's typed services, so they go over the SDK's HTTP client
// directly.
func (c *openAIConn) postRaw(ctx context.Context, path string, body any) ([]byte, error) {
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("marshal request: %w", err)
	}
	baseURL := c.baseURL
	if baseURL == "" {
		baseURL = openAIDefaultBaseURL
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+path, bytes.NewReader(raw))
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.apiKey)

	httpClient := c.httpClient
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

// encodeOpenAI renders the transcript and tools with the shared encoder. The
// capabilities are the client's own effective set, stamped at construction.
func encodeOpenAI(ctx context.Context, t *history.ModelTranscript, opts *LLMOptions, media common.MediaStore, taskRole string, caps Capabilities) ([]openAIMessage, []openAITool, error) {
	if opts == nil {
		opts = &LLMOptions{}
	}
	enc := encoder{vendorIDs: vendorToolCallIDs(t), noteRole: openAIRoleDeveloper, taskRole: taskRole, media: media, caps: caps}
	messages, err := enc.encodeTranscript(ctx, t, opts.SystemPrompt)
	if err != nil {
		return nil, nil, err
	}
	tools, additional := encodeTools(opts.Tools, caps)
	tools = append(tools, additional...)
	return messages, tools, nil
}

// encodeOpenAICompaction renders the transcript for a compaction call: no
// system prompt and no tools, just the conversation.
func encodeOpenAICompaction(ctx context.Context, t *history.ModelTranscript, caps Capabilities, media common.MediaStore, taskRole string) ([]openAIMessage, error) {
	enc := encoder{vendorIDs: vendorToolCallIDs(t), noteRole: openAIRoleDeveloper, taskRole: taskRole, media: media, caps: caps}
	messages, err := enc.encodeTranscript(ctx, t, "")
	if err != nil {
		return nil, fmt.Errorf("encode transcript: %w", err)
	}
	return messages, nil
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
