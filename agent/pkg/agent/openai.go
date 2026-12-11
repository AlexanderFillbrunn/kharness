package agent

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
)

// This file holds the wire-level pieces shared by the OpenAI client and its
// encoders: the error classification and the tool-call argument decoder. The
// client itself lives in openai_sdk.go (official SDK); the transcript encoder
// in openai_encode.go.

const openAIDefaultBaseURL = "https://api.openai.com/v1"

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
