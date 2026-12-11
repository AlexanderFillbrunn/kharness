package catalog

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

// APISpec is one API endpoint in a ModelCatalog: where it is, which wire protocol
// it speaks, the capabilities every model on it gets by default, and the
// models it serves. A model's ref is "<api key>/<model key>".
type APISpec struct {
	API          agent.API            `json:"api" yaml:"api"`
	BaseURL      string               `json:"base_url" yaml:"base_url"`
	Capabilities agent.Capabilities   `json:"capabilities" yaml:"capabilities"`
	Models       map[string]ModelSpec `json:"models" yaml:"models"`
}

// ModelSpec is one model of an APISpec: its context window and the capability
// overrides that win over the API's defaults, field by field.
type ModelSpec struct {
	ContextWindow int                `json:"context_window,omitempty" yaml:"context_window,omitempty"`
	Capabilities  agent.Capabilities `json:"capabilities,omitempty" yaml:"capabilities,omitempty"`
}

// ModelCatalog is a ModelLookup over configured models. Two forms mix:
// nested APIs (APISpec with their models, capabilities layered API-defaults
// under model overrides) and flat entries (Models, fully specified agent.Model
// values taken verbatim, keyed by "<api>/<model>" or the bare model name).
// The nested form is flattened at construction into one index keyed by
// "<api>/<model>", so lookups stay a single map hit.
type ModelCatalog struct {
	APIs   map[string]APISpec     `json:"apis,omitempty" yaml:"apis,omitempty"`
	Models map[string]agent.Model `json:"models,omitempty" yaml:"models,omitempty"`

	// DefaultContextWindow is the window assumed for a model an API does not
	// list and a model entry without one. Zero falls back to the package
	// default. It is not a capability: it is an integer, not a wire feature.
	DefaultContextWindow int `json:"default_context_window,omitempty" yaml:"default_context_window,omitempty"`

	models     map[string]catalogEntry
	byName     map[string]catalogEntry
	flatByName map[string]agent.Model
}

// contextWindowDefault returns the catalog's default context window, or the
// package default where the catalog does not set one.
func (c *ModelCatalog) contextWindowDefault() int {
	if c.DefaultContextWindow > 0 {
		return c.DefaultContextWindow
	}
	return DefaultContextWindow
}

type catalogEntry struct {
	api  APISpec
	spec ModelSpec
}

// NewModelCatalog flattens the nested API specs into the lookup index. A model key
// containing "/" is refused: it would make the flattened ref ambiguous. Flat
// model entries are kept verbatim.
func NewModelCatalog(apis map[string]APISpec, models map[string]agent.Model) (*ModelCatalog, error) {
	c := &ModelCatalog{APIs: apis, Models: models, models: map[string]catalogEntry{}, byName: map[string]catalogEntry{}, flatByName: map[string]agent.Model{}}
	for ref, m := range models {
		if _, name, err := common.SplitRef(ref); err == nil {
			if _, taken := c.flatByName[name]; taken {
				return nil, fmt.Errorf("model name %q is configured under more than one flat key", name)
			}
			c.flatByName[name] = m
		}
	}
	for apiKey, spec := range apis {
		if apiKey == "" {
			return nil, fmt.Errorf("an API is configured with an empty key")
		}
		for name, mspec := range spec.Models {
			if strings.Contains(name, "/") {
				return nil, fmt.Errorf("model key %q under API %q must not contain a slash", name, apiKey)
			}
			ref := apiKey + "/" + name
			if _, taken := c.models[ref]; taken {
				return nil, fmt.Errorf("model %s is configured twice", ref)
			}
			if _, taken := c.byName[name]; taken {
				return nil, fmt.Errorf("model name %q is configured under more than one API", name)
			}
			entry := catalogEntry{api: spec, spec: mspec}
			c.models[ref] = entry
			c.byName[name] = entry
		}
	}
	return c, nil
}

// ParseModelCatalog reads a ModelCatalog from its JSON form.
func ParseModelCatalog(data []byte) (*ModelCatalog, error) {
	var raw struct {
		APIs                 map[string]APISpec     `json:"apis"`
		Models               map[string]agent.Model `json:"models"`
		DefaultContextWindow int                    `json:"default_context_window"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("parse model catalog: %w", err)
	}
	c, err := NewModelCatalog(raw.APIs, raw.Models)
	if err != nil {
		return nil, err
	}
	c.DefaultContextWindow = raw.DefaultContextWindow
	return c, nil
}

// LoadModelCatalog reads and parses the catalog file at path.
func LoadModelCatalog(path string) (*ModelCatalog, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read model catalog: %w", err)
	}
	return ParseModelCatalog(data)
}

// Lookup returns the facts of the model the ref names. Flat entries are taken
// verbatim and win; nested entries resolve to the API's wire type, the model's
// context window (defaulted), and the capabilities layered
// API-defaults-then-model-overrides. A ref naming a known API but a model the
// API does not list resolves with the API's defaults and the default context
// window, so a vendor API works for models added after the catalog was written.
// In both forms the full "<api>/<name>" key wins over the bare model name.
func (c *ModelCatalog) Lookup(ref string) (agent.Model, bool) {
	if m, ok := c.Models[ref]; ok {
		return m, true
	}
	name := ref
	if _, n, err := common.SplitRef(ref); err == nil {
		name = n
	}
	if m, ok := c.Models[name]; ok {
		return m, true
	}
	if m, ok := c.flatByName[name]; ok {
		return m, true
	}
	entry, ok := c.models[ref]
	if !ok {
		entry, ok = c.byName[name]
	}
	if !ok {
		if apiKey, _, err := common.SplitRef(ref); err == nil {
			if api, known := c.APIs[apiKey]; known {
				return agent.Model{
					Ref:           ref,
					API:           api.API,
					ContextWindow: c.contextWindowDefault(),
					Capabilities:  api.Capabilities,
				}, true
			}
		}
		return agent.Model{}, false
	}
	return agent.Model{
		Ref:           ref,
		API:           entry.api.API,
		ContextWindow: orDefault(entry.spec.ContextWindow, c.contextWindowDefault()),
		Capabilities:  entry.api.Capabilities.Or(entry.spec.Capabilities),
	}, true
}
