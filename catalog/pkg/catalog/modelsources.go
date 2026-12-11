package catalog

import (
	"context"
	"fmt"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

// catalogModelResolver resolves model refs through a ModelCatalog: the first
// segment of the ref names the API, the catalog's APISpec says where that API
// lives and which wire protocol it speaks, and the protocol picks the LLM
// implementation. The credential is the caller's — resolved per run and per
// actor, never read here.
type catalogModelResolver struct {
	catalog *ModelCatalog
}

// NewCatalogModelResolver returns an agent.ModelResolver over the catalog's
// APIs. A ref naming an API the catalog does not know is an error, not a
// silent fallback: a typo'd provider name must not hit the wrong endpoint.
func NewCatalogModelResolver(catalog *ModelCatalog) agent.ModelResolver {
	return &catalogModelResolver{catalog: catalog}
}

// ResolveModel builds the LLM for "<api>/<model>" from the API's spec. The
// model's declared capabilities are layered on top of the API's, so a field
// the model set wins and one it left unset falls back to the API's.
func (r *catalogModelResolver) ResolveModel(ctx context.Context, ref, credential string, media common.MediaStore, caps agent.Capabilities) (agent.LLM, error) {
	apiKey, name, err := common.SplitRef(ref)
	if err != nil {
		return nil, err
	}
	spec, ok := r.catalog.APIs[apiKey]
	if !ok {
		return nil, fmt.Errorf("no model source %q in the catalog", apiKey)
	}
	return newLLMForAPI(spec, name, credential, media, caps)
}

// newLLMForAPI picks the LLM implementation by the spec's wire protocol and
// applies the endpoint and the capability sets through the shared
// LLMClientOption interface, whatever the implementation: the API's defaults
// first, the model's declaration on top.
func newLLMForAPI(spec APISpec, name, credential string, media common.MediaStore, caps agent.Capabilities) (agent.LLM, error) {
	opts := []agent.LLMClientOption{agent.WithCapabilities(spec.Capabilities), agent.WithCapabilities(caps)}
	if spec.BaseURL != "" {
		opts = append(opts, agent.WithBaseURL(spec.BaseURL))
	}
	switch spec.API {
	case agent.APIOpenAIChat:
		return agent.NewOpenAIChat(credential, name, media, opts...), nil
	case agent.APIOpenAIResponses:
		return agent.NewOpenAIResponses(credential, name, media, opts...), nil
	case agent.APIAnthropic:
		return agent.NewAnthropic(credential, name, media, opts...), nil
	case agent.APIGemini:
		return agent.NewGemini(credential, name, media, opts...), nil
	}
	return nil, fmt.Errorf("no LLM implementation for API %q", spec.API)
}
