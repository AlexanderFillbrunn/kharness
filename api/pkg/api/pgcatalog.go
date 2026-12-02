package api

import (
	"context"
	"database/sql"
	"embed"
	"encoding/json"
	"errors"
	"time"
)

//go:embed catalog.sql
var catalogSQL embed.FS

// MigrateCatalog applies the catalog schema. It is an explicit step the host
// runs (or not) when the service starts; the store constructors do no DDL.
func MigrateCatalog(ctx context.Context, db *sql.DB) error {
	schema, err := catalogSQL.ReadFile("catalog.sql")
	if err != nil {
		return err
	}
	_, err = db.ExecContext(ctx, string(schema))
	return err
}

// PGAgentStore is the AgentStore on Postgres: the agents table in the same
// database as the event log (which pginfra owns).
type PGAgentStore struct {
	db *sql.DB
}

// NewPGAgentStore returns the Postgres agent store. It assumes MigrateCatalog
// has run.
func NewPGAgentStore(db *sql.DB) *PGAgentStore {
	return &PGAgentStore{db: db}
}

func (c *PGAgentStore) CreateAgent(ctx context.Context, def AgentDef) error {
	now := time.Now()
	if def.CreatedAt.IsZero() {
		def.CreatedAt = now
	}
	def.UpdatedAt = now
	_, err := c.db.ExecContext(ctx,
		`INSERT INTO kharness_agents (name, description, system_prompt, config, created_at, updated_at)
		 VALUES ($1, $2, $3, $4, $5, $6)`,
		def.Name, def.Description, def.SystemPrompt, def.Config, def.CreatedAt, def.UpdatedAt)
	return err
}

func (c *PGAgentStore) ListAgents(ctx context.Context) ([]AgentDef, error) {
	rows, err := c.db.QueryContext(ctx,
		`SELECT name, description, system_prompt, config, created_at, updated_at FROM kharness_agents ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []AgentDef
	for rows.Next() {
		var a AgentDef
		if err := rows.Scan(&a.Name, &a.Description, &a.SystemPrompt, &a.Config, &a.CreatedAt, &a.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (c *PGAgentStore) GetAgent(ctx context.Context, name string) (*AgentDef, error) {
	var a AgentDef
	err := c.db.QueryRowContext(ctx,
		`SELECT name, description, system_prompt, config, created_at, updated_at FROM kharness_agents WHERE name = $1`, name).
		Scan(&a.Name, &a.Description, &a.SystemPrompt, &a.Config, &a.CreatedAt, &a.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return &a, nil
}

func (c *PGAgentStore) UpdateAgent(ctx context.Context, def AgentDef) error {
	res, err := c.db.ExecContext(ctx,
		`UPDATE kharness_agents SET description = $2, system_prompt = $3, config = $4, updated_at = $5 WHERE name = $1`,
		def.Name, def.Description, def.SystemPrompt, def.Config, time.Now())
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

func (c *PGAgentStore) DeleteAgent(ctx context.Context, name string) error {
	res, err := c.db.ExecContext(ctx, `DELETE FROM kharness_agents WHERE name = $1`, name)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

// PGSessionStore is the SessionStore on Postgres: the sessions table in the
// same database as the event log.
type PGSessionStore struct {
	db *sql.DB
}

// NewPGSessionStore returns the Postgres session store. It assumes
// MigrateCatalog has run.
func NewPGSessionStore(db *sql.DB) *PGSessionStore {
	return &PGSessionStore{db: db}
}

func (c *PGSessionStore) CreateSession(ctx context.Context, s Session) error {
	if s.OpenedAt.IsZero() {
		s.OpenedAt = time.Now()
	}
	actorJSON, err := json.Marshal(s.Actor)
	if err != nil {
		return err
	}
	modesJSON, err := json.Marshal(s.Modes)
	if err != nil {
		return err
	}
	_, err = c.db.ExecContext(ctx,
		`INSERT INTO kharness_api_sessions (id, agent, actor, modes, opened_at) VALUES ($1, $2, $3, $4, $5)`,
		s.ID, s.Agent, actorJSON, modesJSON, s.OpenedAt)
	return err
}

func scanSession(s *Session, actorJSON, modesJSON []byte) error {
	if err := json.Unmarshal(actorJSON, &s.Actor); err != nil {
		return err
	}
	if len(modesJSON) > 0 {
		if err := json.Unmarshal(modesJSON, &s.Modes); err != nil {
			return err
		}
	}
	return nil
}

func (c *PGSessionStore) ListSessions(ctx context.Context, agent string) ([]Session, error) {
	query := `SELECT id, agent, actor, modes, opened_at FROM kharness_api_sessions`
	args := []any{}
	if agent != "" {
		query += ` WHERE agent = $1`
		args = append(args, agent)
	}
	query += ` ORDER BY opened_at`
	rows, err := c.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []Session
	for rows.Next() {
		var s Session
		var actorJSON, modesJSON []byte
		if err := rows.Scan(&s.ID, &s.Agent, &actorJSON, &modesJSON, &s.OpenedAt); err != nil {
			return nil, err
		}
		if err := scanSession(&s, actorJSON, modesJSON); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (c *PGSessionStore) GetSession(ctx context.Context, id string) (*Session, error) {
	var s Session
	var actorJSON, modesJSON []byte
	err := c.db.QueryRowContext(ctx,
		`SELECT id, agent, actor, modes, opened_at FROM kharness_api_sessions WHERE id = $1`, id).
		Scan(&s.ID, &s.Agent, &actorJSON, &modesJSON, &s.OpenedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if err := scanSession(&s, actorJSON, modesJSON); err != nil {
		return nil, err
	}
	return &s, nil
}

func (c *PGSessionStore) DeleteSession(ctx context.Context, id string) error {
	res, err := c.db.ExecContext(ctx, `DELETE FROM kharness_api_sessions WHERE id = $1`, id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}
