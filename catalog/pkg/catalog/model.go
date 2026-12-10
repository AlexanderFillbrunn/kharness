package catalog

import (
	"fillbrunn.ai/kube-agent/agent/pkg/agent"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

// DefaultContextWindow is the context window a model unknown to the catalog
// is assumed to have.
const DefaultContextWindow = 32000

// ModelCatalog looks up the facts of a model by its "<source>/<name>"
// reference. A miss is not an error: the caller falls back to DefaultModel.
type ModelCatalog interface {
	Lookup(ref string) (agent.Model, bool)
}

// MapModelCatalog is a ModelCatalog over a static map, keyed by
// "<source>/<name>" or by the bare model name.
type MapModelCatalog map[string]agent.Model

// Lookup returns the model the ref names, or false. The full
// "<source>/<name>" key wins over the bare model name.
func (m MapModelCatalog) Lookup(ref string) (agent.Model, bool) {
	if v, ok := m[ref]; ok {
		return v, true
	}
	_, name, err := common.SplitRef(ref)
	if err != nil {
		return agent.Model{}, false
	}
	if v, ok := m[name]; ok {
		return v, true
	}
	return agent.Model{}, false
}

// DefaultModel is the fallback for a model the catalog does not know: it
// still runs, with the default context window, the default API and every
// capability unset — the accessors read unset as false, so an unknown model
// is assumed to support nothing beyond what its implementation's defaults say.
func DefaultModel(ref string) agent.Model {
	return agent.Model{Ref: ref, API: agent.APIOpenAIChat, ContextWindow: DefaultContextWindow}
}

// LookupModel resolves a "<source>/<name>" ref to its catalog facts, falling
// back to DefaultModel where the catalog is nil or does not know it. There is
// no built-in catalog of well-known models — the facts go stale quickly — so
// a deployment passes its own ModelCatalog or none.
func LookupModel(c ModelCatalog, ref string) agent.Model {
	if c != nil {
		if m, ok := c.Lookup(ref); ok {
			m.Ref = ref
			return m
		}
	}
	return DefaultModel(ref)
}
