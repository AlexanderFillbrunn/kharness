package agent

import (
	"context"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
)

// geminiCompletion is one generateContent response, however it arrived.
type geminiCompletion struct {
	model        string
	content      string
	toolCalls    []LLMToolCall
	finishReason string
	usage        *geminiUsage
}

// geminiResponse is the body of a generateContent call, streamed or not: a
// stream sends one partial response per chunk, and the SDK's response type
// marshals back to this wire shape.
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

// geminiUsage is what the provider says the exchange cost.
type geminiUsage struct {
	PromptTokenCount        int `json:"promptTokenCount"`
	CachedContentTokenCount int `json:"cachedContentTokenCount"`
	CandidatesTokenCount    int `json:"candidatesTokenCount"`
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

// completionFromGemini assembles a completion from a non-streamed response.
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

// applyGeminiChunk folds one stream chunk into the completion being assembled.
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

