package agent

import (
	"sync"
	"time"
)

// Cache is a worker's cache of built agents, keyed by the id the work item
// named, with the revision each was built from — a changed definition
// rebuilds, an unchanged one is reused.
type Cache struct {
	mu     sync.Mutex
	agents map[string]builtAgent
}

// newCache returns an empty agent cache.
func newCache() *Cache {
	return &Cache{agents: map[string]builtAgent{}}
}

// builtAgent is one cached agent and the revision its spec was read at.
type builtAgent struct {
	agent    *AgentLoop
	revision time.Time
}

// loopFor returns the cached agent for id, building it from the spec when
// there is none yet or the spec's revision moved past the cached one.
func (c *Cache) loopFor(id string, spec AgentSpec) (*AgentLoop, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if b, ok := c.agents[id]; ok && !spec.Revision.After(b.revision) {
		return b.agent, nil
	}
	loop, err := NewAgentLoop(spec.Config, spec.Options...)
	if err != nil {
		return nil, err
	}
	c.agents[id] = builtAgent{agent: loop, revision: spec.Revision}
	return loop, nil
}
