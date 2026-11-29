package api

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"sync"
	"time"

	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// AgentDef is one agent definition as the catalog stores it.
type AgentDef struct {
	Name         string          `json:"name"`
	Description  string          `json:"description,omitempty"`
	SystemPrompt string          `json:"system_prompt,omitempty"`
	Config       json.RawMessage `json:"config,omitempty"`
	CreatedAt    time.Time       `json:"created_at"`
	UpdatedAt    time.Time       `json:"updated_at"`
}

// Session is one conversation with one agent, as the catalog stores it. The
// session's event log lives in the EventPersistor, not here.
type Session struct {
	ID       string      `json:"id"`
	Agent    string      `json:"agent"`
	Actor    users.Actor `json:"actor"`
	OpenedAt time.Time   `json:"opened_at"`
}

// ErrNotFound is a catalog miss.
var ErrNotFound = errors.New("not found")

// MemCatalog is an in-memory Catalog: for tests and single-process dev runs.
type MemCatalog struct {
	mu       sync.Mutex
	agents   map[string]AgentDef
	sessions map[string]Session
}

// NewMemCatalog returns an empty in-memory catalog.
func NewMemCatalog() *MemCatalog {
	return &MemCatalog{agents: map[string]AgentDef{}, sessions: map[string]Session{}}
}

func (c *MemCatalog) CreateAgent(_ context.Context, def AgentDef) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	if def.CreatedAt.IsZero() {
		def.CreatedAt = now
	}
	def.UpdatedAt = now
	c.agents[def.Name] = def
	return nil
}

func (c *MemCatalog) ListAgents(_ context.Context) ([]AgentDef, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]AgentDef, 0, len(c.agents))
	for _, a := range c.agents {
		out = append(out, a)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func (c *MemCatalog) GetAgent(_ context.Context, name string) (*AgentDef, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	a, ok := c.agents[name]
	if !ok {
		return nil, ErrNotFound
	}
	return &a, nil
}

func (c *MemCatalog) UpdateAgent(_ context.Context, def AgentDef) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	old, ok := c.agents[def.Name]
	if !ok {
		return ErrNotFound
	}
	def.CreatedAt = old.CreatedAt
	def.UpdatedAt = time.Now()
	c.agents[def.Name] = def
	return nil
}

func (c *MemCatalog) DeleteAgent(_ context.Context, name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.agents[name]; !ok {
		return ErrNotFound
	}
	delete(c.agents, name)
	return nil
}

func (c *MemCatalog) CreateSession(_ context.Context, s Session) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if s.OpenedAt.IsZero() {
		s.OpenedAt = time.Now()
	}
	c.sessions[s.ID] = s
	return nil
}

func (c *MemCatalog) ListSessions(_ context.Context, agent string) ([]Session, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []Session
	for _, s := range c.sessions {
		if agent == "" || s.Agent == agent {
			out = append(out, s)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].OpenedAt.Before(out[j].OpenedAt) })
	return out, nil
}

func (c *MemCatalog) GetSession(_ context.Context, id string) (*Session, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s, ok := c.sessions[id]
	if !ok {
		return nil, ErrNotFound
	}
	return &s, nil
}

func (c *MemCatalog) DeleteSession(_ context.Context, id string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.sessions[id]; !ok {
		return ErrNotFound
	}
	delete(c.sessions, id)
	return nil
}
