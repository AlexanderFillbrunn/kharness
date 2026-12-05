package agent

import (
	"context"
	"fmt"

	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/history"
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
	Ref           string // "<source>/<name>"
	API           API
	ContextWindow int
	Reasoning     bool
	// DefaultTaskRole is the provider role a task-opened arc's opening
	// message is carried under where the API has an operator role.
	DefaultTaskRole string
}

// DefaultContextWindow is the context window a model unknown to the catalog
// is assumed to have.
const DefaultContextWindow = 32000

// ModelCatalog looks up the facts of a model by its "<source>/<name>"
// reference. A miss is not an error: the caller falls back to DefaultModel.
type ModelCatalog interface {
	Lookup(ref string) (Model, bool)
}

// MapModelCatalog is a ModelCatalog over a static map, keyed by
// "<source>/<name>" or by the bare model name.
type MapModelCatalog map[string]Model

// Lookup returns the model the ref names, or false. The full
// "<source>/<name>" key wins over the bare model name.
func (m MapModelCatalog) Lookup(ref string) (Model, bool) {
	if v, ok := m[ref]; ok {
		return v, true
	}
	_, name, err := common.SplitRef(ref)
	if err != nil {
		return Model{}, false
	}
	if v, ok := m[name]; ok {
		return v, true
	}
	return Model{}, false
}

// DefaultModel is the fallback for a model the catalog does not know: it
// still runs, with the default context window and the default API.
func DefaultModel(ref string) Model {
	return Model{Ref: ref, API: APIOpenAIChat, ContextWindow: DefaultContextWindow, DefaultTaskRole: "user"}
}

// DefaultModelCatalog is the built-in catalog of well-known models.
var DefaultModelCatalog = MapModelCatalog{
	"gpt-5":           {Ref: "gpt-5", API: APIOpenAIResponses, ContextWindow: 400000, Reasoning: true, DefaultTaskRole: "developer"},
	"gpt-5-mini":      {Ref: "gpt-5-mini", API: APIOpenAIResponses, ContextWindow: 400000, Reasoning: true, DefaultTaskRole: "developer"},
	"gpt-4o":          {Ref: "gpt-4o", API: APIOpenAIChat, ContextWindow: 128000, DefaultTaskRole: "developer"},
	"gpt-4o-mini":     {Ref: "gpt-4o-mini", API: APIOpenAIChat, ContextWindow: 128000, DefaultTaskRole: "developer"},
	"claude-sonnet-4": {Ref: "claude-sonnet-4", API: APIAnthropic, ContextWindow: 200000, Reasoning: true, DefaultTaskRole: "user"},
	"claude-opus-4":   {Ref: "claude-opus-4", API: APIAnthropic, ContextWindow: 200000, Reasoning: true, DefaultTaskRole: "user"},
}

// LookupModel resolves a "<source>/<name>" ref to its catalog facts, falling
// back to DefaultModel where the catalog does not know it.
func LookupModel(c ModelCatalog, ref string) Model {
	if c != nil {
		if m, ok := c.Lookup(ref); ok {
			m.Ref = ref
			return m
		}
	}
	return DefaultModel(ref)
}

// Projector maps a log to the transcript shape one provider speaks. The
// generic history projection is the default; a provider overrides it where
// its wire format wants a different shape. The modes are the session's,
// passed through by the agent; the limits come from the agent's config.
type Projector interface {
	Project(h *history.History, arcID string, modes history.Modes, opts ...history.ProjectionOptions) (*history.ModelTranscript, error)
}

// caller is the answering half of an LLM: the calls over an already-projected
// transcript. It exists so Projected can pair a bare client with the generic
// projection without an ambiguous Project selector.
type caller interface {
	StreamResponse(ctx context.Context, transcript *history.ModelTranscript, opts *LLMOptions, tokSink common.Sink[Token]) (*LLMResponse, error)
	Response(ctx context.Context, transcript *history.ModelTranscript, opts *LLMOptions) (*LLMResponse, error)
}

// Projected pairs a caller with the generic history projection, for a model
// implementation that has no wire format of its own to project for.
type Projected struct {
	caller
	HistoryProjector
}

// WithHistoryProjection pairs a transcript-answering model client with the
// generic history projection, for a client that has no wire format of its own
// to project for.
func WithHistoryProjection(m caller) LLM {
	return Projected{caller: m}
}

// HistoryProjector is the default projector: the generic history projection.
type HistoryProjector struct{}

// Project delegates to the history's own projection.
func (HistoryProjector) Project(h *history.History, arcID string, modes history.Modes, opts ...history.ProjectionOptions) (*history.ModelTranscript, error) {
	return h.Project(arcID, modes, opts...)
}

// ModelFactory builds the model for one model of a source: resolves the
// credentials for the actor in ctx via the store and constructs the client
// (the source's base URL & co. are captured in the closure). The client
// carries its own projection — see LLM.
type ModelFactory func(ctx context.Context, secrets common.SecretStore, name string) (LLM, error)

// ModelResolver resolves a model ref "<source>/<name>" to a ready model.
type ModelResolver interface {
	ResolveModel(ctx context.Context, ref string, secrets common.SecretStore) (LLM, error)
}

// MapModelResolvers is the default resolver: factories keyed by source; the
// ref is split on the first "/" and the source's factory builds the model.
// A database- or vault-backed lookup later is just another ModelResolver.
type MapModelResolvers map[string]ModelFactory

// ResolveModel resolves the ref through the source's factory.
func (m MapModelResolvers) ResolveModel(ctx context.Context, ref string, secrets common.SecretStore) (LLM, error) {
	source, name, err := common.SplitRef(ref)
	if err != nil {
		return nil, err
	}
	factory, ok := m[source]
	if !ok {
		return nil, fmt.Errorf("no model source %q", source)
	}
	return factory(ctx, secrets, name)
}
