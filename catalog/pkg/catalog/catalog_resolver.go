package catalog

import (
	"context"
	"fmt"
	"sync"
	"time"

	"fillbrunn.ai/kube-agent/agent/pkg/agent"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

// CatalogResolver builds agents from the catalog's agent definitions. A
// definition is rebuilt when its UpdatedAt moves — one arc sees one
// consistent agent, and a changed definition takes effect on the next arc.
type CatalogResolver struct {
	agents       AgentStore
	toolSources  map[string]agent.ToolProvider
	skillSources map[string]agent.SkillSource
	taskSources  map[string]agent.TaskSource
	models       agent.ModelResolver
	modelCatalog ModelCatalog
	secrets      common.SecretStore
	options      []agent.AgentOption
	cache        bool

	mu         sync.Mutex
	builtAt    map[string]time.Time
	agentsByID map[string]*agent.AgentLoop
}

// NewCatalogResolver reads agent definitions from the store, building agents
// from the tool, skill, task and model sources the process holds.
func NewCatalogResolver(agents AgentStore, toolSources map[string]agent.ToolProvider, skillSources map[string]agent.SkillSource, taskSources map[string]agent.TaskSource, models agent.ModelResolver, modelCatalog ModelCatalog, secrets common.SecretStore, options ...agent.AgentOption) *CatalogResolver {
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
		agentsByID:   map[string]*agent.AgentLoop{},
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
// ErrNotFound.
func (c *CatalogResolver) ResolveAgent(ctx context.Context, agentID string) (*agent.AgentLoop, error) {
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
// describes: the compactor the definition's method names plus the stamp for
// the COMPACTED record. It never builds the agent, so a process that only
// compacts pays for neither its tools nor its prompt.
func (c *CatalogResolver) ResolveCompaction(ctx context.Context, agentID string, sessionMedia common.MediaStore) (*agent.Compaction, error) {
	def, err := c.agents.GetAgent(ctx, agentID)
	if err != nil {
		return nil, err
	}
	modelRef := def.Compaction.Model
	if modelRef == "" {
		modelRef = def.Model
	}
	return NewCompactor(ctx, def.Compaction, modelRef, ModelSource{Models: c.models, Catalog: c.modelCatalog, Secrets: c.secrets}, sessionMedia)
}
