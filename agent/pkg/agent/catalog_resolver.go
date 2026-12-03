package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"fillbrunn.ai/kube-agent/proto/pkg/catalog"
)

// CatalogResolver builds agents from the catalog's agent definitions: the
// definition's Config is the opaque AgentSettings blob the worker reads, and
// the system prompt rides on the definition itself. A definition is rebuilt
// when its UpdatedAt moves — one arc sees one consistent agent, and a changed
// definition takes effect on the next arc.
type CatalogResolver struct {
	agents       catalog.AgentStore
	toolSources  map[string]ToolProvider
	skillSources map[string]SkillSource
	taskSources  map[string]TaskSource
	modelSources map[string]ModelFactory
	options      []AgentOption
	cache        bool

	mu         sync.Mutex
	builtAt    map[string]time.Time
	agentsByID map[string]*Agent
}

// NewCatalogResolver reads agent definitions from the store, building agents
// from the tool, skill, task and model sources the process holds.
func NewCatalogResolver(agents catalog.AgentStore, toolSources map[string]ToolProvider, skillSources map[string]SkillSource, taskSources map[string]TaskSource, modelSources map[string]ModelFactory, options ...AgentOption) *CatalogResolver {
	return &CatalogResolver{
		cache:        true,
		agents:       agents,
		toolSources:  toolSources,
		skillSources: skillSources,
		taskSources:  taskSources,
		modelSources: modelSources,
		options:      options,
		builtAt:      map[string]time.Time{},
		agentsByID:   map[string]*Agent{},
	}
}

// WithoutAgentCache disables the built-agent cache and returns the resolver:
// every ResolveAgent then reads the definition and rebuilds, so a changed
// definition is picked up immediately at the cost of a build per arc. The
// default caches per definition and rebuilds only when UpdatedAt moves.
func (c *CatalogResolver) WithoutAgentCache() *CatalogResolver {
	c.cache = false
	return c
}

// ResolveAgent returns the agent the catalog holds under id, rebuilding it
// when the definition changed since the last build. An unknown id is
// catalog.ErrNotFound.
func (c *CatalogResolver) ResolveAgent(ctx context.Context, agentID string) (*Agent, error) {
	def, err := c.agents.GetAgent(ctx, agentID)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cache {
		if ag, ok := c.agentsByID[agentID]; ok && !def.UpdatedAt.After(c.builtAt[agentID]) {
			return ag, nil
		}
	}
	settings, err := settingsOf(def)
	if err != nil {
		return nil, err
	}
	ag, err := buildAgent(settings, c.toolSources, c.skillSources, c.taskSources, c.modelSources, c.options...)
	if err != nil {
		return nil, fmt.Errorf("the agent %q does not build: %w", agentID, err)
	}
	c.builtAt[agentID] = def.UpdatedAt
	c.agentsByID[agentID] = ag
	return ag, nil
}

// settingsOf turns a definition into AgentSettings: the system prompt rides on
// the definition, the rest is the opaque config blob.
func settingsOf(def *catalog.AgentDef) (AgentSettings, error) {
	var settings AgentSettings
	if len(def.Config) > 0 {
		if err := json.Unmarshal(def.Config, &settings); err != nil {
			return AgentSettings{}, fmt.Errorf("the config of agent %q does not parse: %w", def.Name, err)
		}
	}
	if settings.SystemPrompt == "" {
		settings.SystemPrompt = def.SystemPrompt
	}
	if settings.Model.Name == "" || settings.Model.Source == "" {
		return AgentSettings{}, errors.New("the definition names no model to ask")
	}
	return settings, nil
}
