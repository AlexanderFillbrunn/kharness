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

// Capabilities is what one model and its API support beyond the basics: the
// wire-level features the agent and the request encoders branch on. Each
// field is tri-state — nil means "not set" — and the accessors resolve nil to
// false, so the zero value is the conservative set: a model that supports
// none of them still runs.
type Capabilities struct {
	Tools              *bool `json:"tools,omitempty" yaml:"tools,omitempty"`                             // accepts a tools array at all
	AdditionalTools    *bool `json:"additional_tools,omitempty" yaml:"additional_tools,omitempty"`       // a native channel for activated deferred tools
	Media              *bool `json:"media,omitempty" yaml:"media,omitempty"`                             // accepts image and other media content parts
	Reasoning          *bool `json:"reasoning,omitempty" yaml:"reasoning,omitempty"`                     // carries reasoning with its messages
	ProviderCompaction *bool `json:"provider_compaction,omitempty" yaml:"provider_compaction,omitempty"` // the endpoint serves the provider's compaction endpoint
}

// SupportsTools reports whether the model accepts a tools array at all.
func (c Capabilities) SupportsTools() bool { return c.Tools != nil && *c.Tools }

// SupportsAdditionalTools reports whether the API has a native channel for
// activated deferred tools, as opposed to appending them to the tool list.
func (c Capabilities) SupportsAdditionalTools() bool {
	return c.AdditionalTools != nil && *c.AdditionalTools
}

// SupportsMedia reports whether the model accepts media content parts.
func (c Capabilities) SupportsMedia() bool { return c.Media != nil && *c.Media }

// SupportsReasoning reports whether the model carries reasoning with its messages.
func (c Capabilities) SupportsReasoning() bool { return c.Reasoning != nil && *c.Reasoning }

// SupportsProviderCompaction reports whether the endpoint serves the
// provider's compaction endpoint.
func (c Capabilities) SupportsProviderCompaction() bool {
	return c.ProviderCompaction != nil && *c.ProviderCompaction
}

// Or merges two sets field by field: over's value wins where it is set, c's
// where it is not. It layers capability defaults — an implementation's own
// defaults under the model's declared ones.
func (c Capabilities) Or(over Capabilities) Capabilities {
	return Capabilities{
		Tools:              firstSet(over.Tools, c.Tools),
		AdditionalTools:    firstSet(over.AdditionalTools, c.AdditionalTools),
		Media:              firstSet(over.Media, c.Media),
		Reasoning:          firstSet(over.Reasoning, c.Reasoning),
		ProviderCompaction: firstSet(over.ProviderCompaction, c.ProviderCompaction),
	}
}

// firstSet returns a where it is set, b otherwise.
func firstSet[T any](a, b *T) *T {
	if a != nil {
		return a
	}
	return b
}

// Model is one model resolved from a "<source>/<name>" reference: the facts
// the agent and the worker reason about. It holds no credentials.
type Model struct {
	Ref           string       `yaml:"ref"` // "<source>/<name>"
	API           API          `yaml:"api"`
	ContextWindow int          `yaml:"context_window"`
	Capabilities  Capabilities `yaml:"capabilities"`
}

// ModelFactory builds the model for one model of a source from an
// already-resolved credential: the source's base URL & co. are captured in
// the closure, and the credential, the session-scoped media store and the
// model's declared capabilities arrive as plain values, applied at
// construction. Resolving the credential is the caller's job — the worker,
// per run and per actor; a factory is a pure constructor of (name,
// credential, media, caps).
type ModelFactory func(ctx context.Context, name, credential string, media common.MediaStore, caps Capabilities) (LLM, error)

// ModelResolver resolves a model ref "<source>/<name>" to a ready model. The
// capabilities are the model's declared ones from the agent's model facts;
// the resolver layers them into the client at construction so the client's
// own defaults are the effective set from the first call on.
type ModelResolver interface {
	ResolveModel(ctx context.Context, ref, credential string, media common.MediaStore, caps Capabilities) (LLM, error)
}

// MapModelResolvers is the default resolver: factories keyed by source; the
// ref is split on the first "/" and the source's factory builds the model.
// A database- or vault-backed lookup later is just another ModelResolver.
type MapModelResolvers map[string]ModelFactory

// ResolveModel resolves the ref through the source's factory.
func (m MapModelResolvers) ResolveModel(ctx context.Context, ref, credential string, media common.MediaStore, caps Capabilities) (LLM, error) {
	source, name, err := common.SplitRef(ref)
	if err != nil {
		return nil, err
	}
	factory, ok := m[source]
	if !ok {
		return nil, fmt.Errorf("no model source %q", source)
	}
	return factory(ctx, name, credential, media, caps)
}
