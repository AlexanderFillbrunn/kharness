package agent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strings"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/events"
)

const (
	anthropicDefaultBaseURL   = "https://api.anthropic.com/v1"
	anthropicVersion          = "2023-06-01"
	anthropicDefaultMaxTokens = 8192
)

// anthropicCompletion is one Messages API response, however it arrived.
type anthropicCompletion struct {
	vendorID   string
	model      string
	content    string
	toolCalls  []anthropicToolCall
	stopReason string
	usage      *anthropicUsage
}

type anthropicToolCall struct {
	ID    string
	Name  string
	Input any
}

// anthropicUsage is what the provider says the exchange cost. Cache reads are
// counted within InputTokens rather than alongside it.
type anthropicUsage struct {
	InputTokens          int `json:"input_tokens"`
	OutputTokens         int `json:"output_tokens"`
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

// anthropicResponse is the non-streamed body of a Messages API call.
type anthropicResponse struct {
	ID         string           `json:"id"`
	Model      string           `json:"model"`
	Content    []anthropicBlock `json:"content"`
	StopReason string           `json:"stop_reason"`
	Usage      *anthropicUsage  `json:"usage"`
}

// completionFromBlocks assembles a completion from a response's content blocks.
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

// anthropicEvent is one server-sent event of a streamed response, the wire
// shape the SDK's event union marshals back to.
type anthropicEvent struct {
	Type         string             `json:"type"`
	Message      *anthropicResponse `json:"message"`
	Index        int                `json:"index"`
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

// applyAnthropicEvent folds one stream event into the completion being
// assembled.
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
	case "error":
		if event.Error != nil {
			return &LLMError{Status: http.StatusOK, Type: event.Error.Type, Message: event.Error.Message}
		}
	}
	return nil
}

// anthropicCallID derives an identifier for a tool call the projection
// synthesized, which never had a provider ID.
func anthropicCallID(logID string) string {
	sum := sha256.Sum256([]byte(logID))
	return "toolu_" + hex.EncodeToString(sum[:])[:24]
}

