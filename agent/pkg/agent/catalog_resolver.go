package agent

import (
	"context"
	"fmt"
	"sync"
	"time"

	"fillbrunn.ai/kube-agent/proto/pkg/catalog"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// CatalogResolver builds agents from the catalog's agent definitions. A
// definition is rebuilt when its UpdatedAt moves — one arc sees one
// consistent agent, and a changed definition takes effect on the next arc.
type CatalogResolver struct {
	agents       catalog.AgentStore
	toolSources  map[string]ToolProvider
	skillSources map[string]SkillSource
	taskSources  map[string]TaskSource
	models       ModelResolver
	modelCatalog ModelCatalog
	secrets      common.SecretStore
	options      []AgentOption
	cache        bool

	mu         sync.Mutex
	builtAt    map[string]time.Time
	agentsByID map[string]*AgentLoop
}

// NewCatalogResolver reads agent definitions from the store, building agents
// from the tool, skill, task and model sources the process holds.
func NewCatalogResolver(agents catalog.AgentStore, toolSources map[string]ToolProvider, skillSources map[string]SkillSource, taskSources map[string]TaskSource, models ModelResolver, modelCatalog ModelCatalog, secrets common.SecretStore, options ...AgentOption) *CatalogResolver {
	return &CatalogResolver{
		cache:        true,
		agents:       agents,
		toolSources:  toolSources,
		skillSources: skillSources,
		taskSources:  taskSources,
		models:       models,
		modelCatalog: modelCatalog,
		secrets:      secrets,
		options:      options,
		builtAt:      map[string]time.Time{},
		agentsByID:   map[string]*AgentLoop{},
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
func (c *CatalogResolver) ResolveAgent(ctx context.Context, agentID string) (*AgentLoop, error) {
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
	if def.Model == "" {
		return nil, fmt.Errorf("the definition of agent %q names no model to ask", agentID)
	}
	ag, err := buildAgent(ctx, *def, c.toolSources, c.skillSources, c.taskSources, c.models, c.modelCatalog, c.secrets, c.options...)
	if err != nil {
		return nil, fmt.Errorf("the agent %q does not build: %w", agentID, err)
	}
	c.builtAt[agentID] = def.UpdatedAt
	c.agentsByID[agentID] = ag
	return ag, nil
}

// ResolveCompaction equips a compaction under any agent this resolver
// describes: the compactor the definition's method names and the limits from
// the same enriched CompactionConfig the agent runs on. It never builds the
// agent, so a process that only compacts pays for neither its tools nor its
// prompt.
// ResolveCompaction equips a compaction under any agent this resolver
// describes: the compactor the definition's method names and the limits from
// the same enriched CompactionConfig the agent runs on. It never builds the
// agent, so a process that only compacts pays for neither its tools nor its
// prompt.
func (c *CatalogResolver) ResolveCompaction(ctx context.Context, agentID string, actor users.Actor, sessionMedia common.MediaStore) (*CompactionPlan, error) {
	def, err := c.agents.GetAgent(ctx, agentID)
	if err != nil {
		return nil, err
	}
	return compactionPlan(ctx, *def, c.models, c.modelCatalog, c.secrets, actor, sessionMedia)
}
