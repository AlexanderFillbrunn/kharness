package api

import (
	"context"
	"database/sql"
	"embed"
	"encoding/json"
	"errors"
	"time"

	"fillbrunn.ai/kube-agent/proto/pkg/catalog"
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

// dataJSON marshals a Data map for a jsonb column; a nil map writes NULL.
func dataJSON(data map[string]any) []byte {
	if data == nil {
		return nil
	}
	raw, err := json.Marshal(data)
	if err != nil {
		return nil
	}
	return raw
}

// scanData unmarshals a jsonb column into a Data map; NULL and 'null' leave
// the map nil.
func scanData(raw []byte, data *map[string]any) error {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	return json.Unmarshal(raw, data)
}

// PGAgentStore is the catalog.AgentStore on Postgres: the agents table in the
// same database as the event log (which pginfra owns).
type PGAgentStore struct {
	db *sql.DB
}

// NewPGAgentStore returns the Postgres agent store. It assumes MigrateCatalog
// has run.
func NewPGAgentStore(db *sql.DB) *PGAgentStore {
	return &PGAgentStore{db: db}
}

func (c *PGAgentStore) CreateAgent(ctx context.Context, def catalog.AgentDef) error {
	now := time.Now()
	if def.CreatedAt.IsZero() {
		def.CreatedAt = now
	}
	def.UpdatedAt = now
	_, err := c.db.ExecContext(ctx,
		`INSERT INTO kharness_agents (name, description, system_prompt, config, data, created_at, updated_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		def.Name, def.Description, def.SystemPrompt, def.Config, dataJSON(def.Data), def.CreatedAt, def.UpdatedAt)
	return err
}

func (c *PGAgentStore) ListAgents(ctx context.Context) ([]catalog.AgentDef, error) {
	rows, err := c.db.QueryContext(ctx,
		`SELECT name, description, system_prompt, config, data, created_at, updated_at FROM kharness_agents ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []catalog.AgentDef
	for rows.Next() {
		var a catalog.AgentDef
		var data []byte
		if err := rows.Scan(&a.Name, &a.Description, &a.SystemPrompt, &a.Config, &data, &a.CreatedAt, &a.UpdatedAt); err != nil {
			return nil, err
		}
		if err := scanData(data, &a.Data); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (c *PGAgentStore) GetAgent(ctx context.Context, name string) (*catalog.AgentDef, error) {
	var a catalog.AgentDef
	var data []byte
	err := c.db.QueryRowContext(ctx,
		`SELECT name, description, system_prompt, config, data, created_at, updated_at FROM kharness_agents WHERE name = $1`, name).
		Scan(&a.Name, &a.Description, &a.SystemPrompt, &a.Config, &data, &a.CreatedAt, &a.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, catalog.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if err := scanData(data, &a.Data); err != nil {
		return nil, err
	}
	return &a, nil
}

func (c *PGAgentStore) UpdateAgent(ctx context.Context, def catalog.AgentDef) error {
	res, err := c.db.ExecContext(ctx,
		`UPDATE kharness_agents SET description = $2, system_prompt = $3, config = $4, data = $5, updated_at = $6 WHERE name = $1`,
		def.Name, def.Description, def.SystemPrompt, def.Config, dataJSON(def.Data), time.Now())
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return catalog.ErrNotFound
	}
	return nil
}

func (c *PGAgentStore) DeleteAgent(ctx context.Context, name string) error {
	res, err := c.db.ExecContext(ctx, `DELETE FROM kharness_agents WHERE name = $1`, name)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return catalog.ErrNotFound
	}
	return nil
}

// PGSessionStore is the catalog.SessionStore on Postgres: the sessions table
// in the same database as the event log.
type PGSessionStore struct {
	db *sql.DB
}

// NewPGSessionStore returns the Postgres session store. It assumes
// MigrateCatalog has run.
func NewPGSessionStore(db *sql.DB) *PGSessionStore {
	return &PGSessionStore{db: db}
}

func (c *PGSessionStore) CreateSession(ctx context.Context, s catalog.Session) error {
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
		`INSERT INTO kharness_api_sessions (id, agent, actor, modes, data, opened_at) VALUES ($1, $2, $3, $4, $5, $6)`,
		s.ID, s.Agent, actorJSON, modesJSON, dataJSON(s.Data), s.OpenedAt)
	return err
}

func scanSession(s *catalog.Session, actorJSON, modesJSON, dataJSON []byte) error {
	if err := json.Unmarshal(actorJSON, &s.Actor); err != nil {
		return err
	}
	if len(modesJSON) > 0 {
		if err := json.Unmarshal(modesJSON, &s.Modes); err != nil {
			return err
		}
	}
	return scanData(dataJSON, &s.Data)
}

func (c *PGSessionStore) ListSessions(ctx context.Context, agent string) ([]catalog.Session, error) {
	query := `SELECT id, agent, actor, modes, data, opened_at FROM kharness_api_sessions`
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
	var out []catalog.Session
	for rows.Next() {
		var s catalog.Session
		var actorJSON, modesJSON, data []byte
		if err := rows.Scan(&s.ID, &s.Agent, &actorJSON, &modesJSON, &data, &s.OpenedAt); err != nil {
			return nil, err
		}
		if err := scanSession(&s, actorJSON, modesJSON, data); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

func (c *PGSessionStore) GetSession(ctx context.Context, id string) (*catalog.Session, error) {
	var s catalog.Session
	var actorJSON, modesJSON, data []byte
	err := c.db.QueryRowContext(ctx,
		`SELECT id, agent, actor, modes, data, opened_at FROM kharness_api_sessions WHERE id = $1`, id).
		Scan(&s.ID, &s.Agent, &actorJSON, &modesJSON, &data, &s.OpenedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, catalog.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if err := scanSession(&s, actorJSON, modesJSON, data); err != nil {
		return nil, err
	}
	return &s, nil
}

func (c *PGSessionStore) UpdateSession(ctx context.Context, s catalog.Session) error {
	actorJSON, err := json.Marshal(s.Actor)
	if err != nil {
		return err
	}
	modesJSON, err := json.Marshal(s.Modes)
	if err != nil {
		return err
	}
	res, err := c.db.ExecContext(ctx,
		`UPDATE kharness_api_sessions SET agent = $2, actor = $3, modes = $4, data = $5 WHERE id = $1`,
		s.ID, s.Agent, actorJSON, modesJSON, dataJSON(s.Data))
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return catalog.ErrNotFound
	}
	return nil
}

func (c *PGSessionStore) DeleteSession(ctx context.Context, id string) error {
	res, err := c.db.ExecContext(ctx, `DELETE FROM kharness_api_sessions WHERE id = $1`, id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return catalog.ErrNotFound
	}
	return nil
}
