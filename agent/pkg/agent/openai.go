package agent

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
)

// This file holds the wire-level pieces shared by the OpenAI client and its
// encoders: the error classification, the SSE reader, the stream-chunk
// assembler and the completion types. The client itself lives in
// openai_sdk.go (official SDK); the transcript encoder in openai_encode.go.

const (
	openAIDefaultBaseURL = "https://api.openai.com/v1"
	openAIDoneSentinel   = "[DONE]"
)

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
	vendorID     string
	model        string
	content      string
	toolCalls    []openAIToolCall
	finishReason string
	usage        *openAIUsage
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
	if chunk.Error != nil {
		// An error object inside an otherwise-200 stream: the status
		// says nothing, so the typed fields carry the complaint.
		return &LLMError{Status: http.StatusOK, Type: chunk.Error.Type, Code: chunk.Error.Code, Message: chunk.Error.Message}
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

// openAIAsResponse turns a completion into the reply the agent records. The
// model the provider reports is preferred over the one that was asked for, so
// the log names the model that ran rather than an alias.
func openAIAsResponse(model string, completion *openAICompletion) *LLMResponse {
	usage := completion.usage.tokenUsage()
	if usage != nil && usage.Input == 0 && usage.Output == 0 {
		// An endpoint that reports an empty usage object reported nothing;
		// a zero in the log has to mean a measured zero.
		usage = nil
	}
	response := &LLMResponse{
		ModelID:    completion.model,
		Content:    completion.content,
		Usage:      usage,
		StopReason: completion.finishReason,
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
