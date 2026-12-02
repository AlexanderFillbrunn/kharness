// Package catalog holds the contracts of the agent/session catalog: the
// records, the store interfaces, and the in-memory stores for tests and
// single-process runs. The api module is one implementation of the API on
// top of these; another host can build its own on the same contracts.
//
// Data on both records is the overflow channel for custom tables: the harness
// never reads it, only lifecycle hooks do. Built-in tables keep a data jsonb
// column as the hook write-target; agents.config stays the one opaque blob
// the worker reads.
package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"sync"
	"time"

	"fillbrunn.ai/kube-agent/proto/pkg/history"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// AgentDef is one agent definition as the stores keep it.
type AgentDef struct {
	Name         string          `json:"name"`
	Description  string          `json:"description,omitempty"`
	SystemPrompt string          `json:"system_prompt,omitempty"`
	Config       json.RawMessage `json:"config,omitempty"`
	// Data carries the columns of a custom agents table the harness does not
	// know; hooks read and write it, the harness ignores it.
	Data      map[string]any `json:"data,omitempty"`
	CreatedAt time.Time      `json:"created_at"`
	UpdatedAt time.Time      `json:"updated_at"`
}

// Session is one conversation with one agent, as the stores keep it. The
// session's event log lives in the EventPersistor, not here. Modes is the
// session-wide projection decision, fixed at creation.
type Session struct {
	ID    string        `json:"id"`
	Agent string        `json:"agent"`
	Actor users.Actor   `json:"actor"`
	Modes history.Modes `json:"modes"`
	// Data carries the columns of a custom sessions table the harness does not
	// know; hooks read and write it, the harness ignores it.
	Data     map[string]any `json:"data,omitempty"`
	OpenedAt time.Time      `json:"opened_at"`
}

// ProjectionModes returns the session's modes, or the defaults when the
// session predates stored modes.
func (s Session) ProjectionModes() history.Modes {
	if s.Modes == (history.Modes{}) {
		return history.DefaultModes()
	}
	return s.Modes
}

// ErrNotFound is a store miss.
var ErrNotFound = errors.New("not found")

// AgentStore keeps agent definitions.
type AgentStore interface {
	CreateAgent(ctx context.Context, def AgentDef) error
	ListAgents(ctx context.Context) ([]AgentDef, error)
	GetAgent(ctx context.Context, name string) (*AgentDef, error)
	UpdateAgent(ctx context.Context, def AgentDef) error
	DeleteAgent(ctx context.Context, name string) error
}

// SessionStore keeps sessions. UpdateSession replaces the stored record's
// mutable fields (modes, data) and keeps the original OpenedAt.
type SessionStore interface {
	CreateSession(ctx context.Context, s Session) error
	ListSessions(ctx context.Context, agent string) ([]Session, error)
	GetSession(ctx context.Context, id string) (*Session, error)
	UpdateSession(ctx context.Context, s Session) error
	DeleteSession(ctx context.Context, id string) error
}

// MemAgentStore is an in-memory AgentStore: for tests and single-process dev
// runs.
type MemAgentStore struct {
	mu     sync.Mutex
	agents map[string]AgentDef
}

// NewMemAgentStore returns an empty in-memory agent store.
func NewMemAgentStore() *MemAgentStore {
	return &MemAgentStore{agents: map[string]AgentDef{}}
}

func (c *MemAgentStore) CreateAgent(_ context.Context, def AgentDef) error {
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

func (c *MemAgentStore) ListAgents(_ context.Context) ([]AgentDef, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]AgentDef, 0, len(c.agents))
	for _, a := range c.agents {
		out = append(out, a)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func (c *MemAgentStore) GetAgent(_ context.Context, name string) (*AgentDef, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	a, ok := c.agents[name]
	if !ok {
		return nil, ErrNotFound
	}
	return &a, nil
}

func (c *MemAgentStore) UpdateAgent(_ context.Context, def AgentDef) error {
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

func (c *MemAgentStore) DeleteAgent(_ context.Context, name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.agents[name]; !ok {
		return ErrNotFound
	}
	delete(c.agents, name)
	return nil
}

// MemSessionStore is an in-memory SessionStore: for tests and single-process
// dev runs.
type MemSessionStore struct {
	mu       sync.Mutex
	sessions map[string]Session
}

// NewMemSessionStore returns an empty in-memory session store.
func NewMemSessionStore() *MemSessionStore {
	return &MemSessionStore{sessions: map[string]Session{}}
}

func (c *MemSessionStore) CreateSession(_ context.Context, s Session) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if s.OpenedAt.IsZero() {
		s.OpenedAt = time.Now()
	}
	c.sessions[s.ID] = s
	return nil
}

func (c *MemSessionStore) ListSessions(_ context.Context, agent string) ([]Session, error) {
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

func (c *MemSessionStore) GetSession(_ context.Context, id string) (*Session, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s, ok := c.sessions[id]
	if !ok {
		return nil, ErrNotFound
	}
	return &s, nil
}

func (c *MemSessionStore) UpdateSession(_ context.Context, s Session) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	old, ok := c.sessions[s.ID]
	if !ok {
		return ErrNotFound
	}
	s.OpenedAt = old.OpenedAt
	c.sessions[s.ID] = s
	return nil
}

func (c *MemSessionStore) DeleteSession(_ context.Context, id string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.sessions[id]; !ok {
		return ErrNotFound
	}
	delete(c.sessions, id)
	return nil
}
