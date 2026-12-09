package agent

import (
	"context"
	"fmt"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

// API is the wire protocol a model source speaks; one LLM implementation
// exists per value. The value is a property of the source (endpoint), not of
// the model name: "local/gpt-5" and "openai/gpt-5" may speak different APIs.
type API string

const (
	APIOpenAIChat      API = "openai-chat"      // OpenAI Chat Completions
	APIOpenAIResponses API = "openai-responses" // OpenAI Responses API
	APIAnthropic       API = "anthropic-messages"
	APIGemini          API = "gemini"
)

// Model is one model resolved from a "<source>/<name>" reference: the catalog
// facts the agent and the worker reason about. It holds no credentials.
type Model struct {
	Ref           string `yaml:"ref"` // "<source>/<name>"
	API           API    `yaml:"api"`
	ContextWindow int    `yaml:"context_window"`
	Reasoning     bool   `yaml:"reasoning"`
	// DefaultTaskRole is the provider role a task-opened arc's opening
	// message is carried under where the API has an operator role.
	DefaultTaskRole string `yaml:"default_task_role"`
}

// ModelFactory builds the model for one model of a source from an
// already-resolved credential: the source's base URL & co. are captured in
// the closure, and the credential, the session-scoped media store and the
// task role arrive as plain values, applied at construction. Resolving the
// credential is the caller's job — the worker, per run and per actor; a
// factory is a pure constructor of (name, credential, media, taskRole).
type ModelFactory func(ctx context.Context, name, credential string, media common.MediaStore, taskRole string) (LLM, error)

// ModelResolver resolves a model ref "<source>/<name>" to a ready model.
type ModelResolver interface {
	ResolveModel(ctx context.Context, ref, credential string, media common.MediaStore, taskRole string) (LLM, error)
}

// MapModelResolvers is the default resolver: factories keyed by source; the
// ref is split on the first "/" and the source's factory builds the model.
// A database- or vault-backed lookup later is just another ModelResolver.
type MapModelResolvers map[string]ModelFactory

// ResolveModel resolves the ref through the source's factory.
func (m MapModelResolvers) ResolveModel(ctx context.Context, ref, credential string, media common.MediaStore, taskRole string) (LLM, error) {
	source, name, err := common.SplitRef(ref)
	if err != nil {
		return nil, err
	}
	factory, ok := m[source]
	if !ok {
		return nil, fmt.Errorf("no model source %q", source)
	}
	return factory(ctx, name, credential, media, taskRole)
}
