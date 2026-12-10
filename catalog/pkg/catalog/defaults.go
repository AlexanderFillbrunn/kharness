package catalog

import (
	"fillbrunn.ai/kube-agent/agent/pkg/agent"
)

// DefaultAPIs are the vendor API specs a deployment starts from: where each
// big vendor's endpoint is, which wire protocol it speaks, and the minimum
// capabilities its models are known to support. The OpenAI API defaults to the
// Responses API; the credential is per API key, so openai-chat and
// openai-responses on the same "openai" key share OPENAI_API_KEY. Mistral is
// OpenAI-compatible and needs no implementation of its own.
func DefaultAPIs() map[string]APISpec {
	return map[string]APISpec{
		"openai": {
			API:     agent.APIOpenAIResponses,
			BaseURL: "https://api.openai.com/v1",
			Capabilities: agent.Capabilities{
				Tools:              new(true),
				AdditionalTools:    new(true),
				Media:              new(true),
				Reasoning:          new(true),
				ProviderCompaction: new(true),
			},
		},
		"anthropic": {
			API:     agent.APIAnthropic,
			BaseURL: "https://api.anthropic.com/v1",
			Capabilities: agent.Capabilities{
				Tools:              new(true),
				AdditionalTools:    new(true),
				Media:              new(true),
				Reasoning:          new(true),
				ProviderCompaction: new(true),
			},
		},
		"mistral": {
			API:     agent.APIOpenAIChat,
			BaseURL: "https://api.mistral.ai/v1",
			Capabilities: agent.Capabilities{
				Tools:     new(true),
				Media:     new(true),
				Reasoning: new(true),
			},
		},
		"google": {
			API:     agent.APIGemini,
			BaseURL: "https://generativelanguage.googleapis.com/v1beta",
			Capabilities: agent.Capabilities{
				Tools:     new(true),
				Media:     new(true),
				Reasoning: new(true),
			},
		},
	}
}

// MergeAPIs layers over on base, API key by API key: an API only in over is
// added, one in both merges field-wise (over wins where set, its models merged
// key-wise with over's model entries winning, themselves merged field-wise),
// and one only in base is kept as it is.
func MergeAPIs(base, over map[string]APISpec) map[string]APISpec {
	out := make(map[string]APISpec, len(base)+len(over))
	for k, v := range base {
		out[k] = v
	}
	for k, o := range over {
		b, ok := out[k]
		if !ok {
			out[k] = o
			continue
		}
		if o.API != "" {
			b.API = o.API
		}
		if o.BaseURL != "" {
			b.BaseURL = o.BaseURL
		}
		b.Capabilities = b.Capabilities.Or(o.Capabilities)
		if b.Models == nil {
			b.Models = map[string]ModelSpec{}
		}
		for name, ms := range o.Models {
			if bm, ok := b.Models[name]; ok {
				if ms.ContextWindow != 0 {
					bm.ContextWindow = ms.ContextWindow
				}
				bm.Capabilities = bm.Capabilities.Or(ms.Capabilities)
				b.Models[name] = bm
			} else {
				b.Models[name] = ms
			}
		}
		out[k] = b
	}
	return out
}

// NewDefaultModelCatalog builds a catalog over the vendor defaults with the
// given API specs and flat model entries layered on top: the user does not
// need to define APIs for the big vendors, and may override any endpoint,
// capability or model of them.
func NewDefaultModelCatalog(apis map[string]APISpec, models map[string]agent.Model) (*ModelCatalog, error) {
	return NewModelCatalog(MergeAPIs(DefaultAPIs(), apis), models)
}
