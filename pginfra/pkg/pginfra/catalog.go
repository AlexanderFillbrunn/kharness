package pginfra

import (
	"context"
	"database/sql"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"fillbrunn.ai/kube-agent/proto/pkg/catalog"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
)

//go:embed catalog.sql
var catalogSQL embed.FS

// sessionsAgentFK is the FK sessions.agent -> agents(name), added only where
// the agents table exists, guarded on pg_constraint so re-running the
// migration is a no-op.
const sessionsAgentFK = "kharness_api_sessions_agent_fkey"

// MigrateCatalog applies the full catalog schema: agents and sessions, plus
// the sessions->agents FK. It is an explicit step the host runs (or not) when
// the service starts; the store constructors do no DDL.
func MigrateCatalog(ctx context.Context, db *sql.DB) error {
	schema, err := catalogSQL.ReadFile("catalog.sql")
	if err != nil {
		return err
	}
	if _, err := db.ExecContext(ctx, string(schema)); err != nil {
		return err
	}
	return addSessionsAgentFK(ctx, db)
}

// MigrateSessionCatalog applies only the sessions table — for a host that
// keeps agent definitions elsewhere. The sessions->agents FK is added iff the
// agents table exists in this database.
func MigrateSessionCatalog(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx,
		`CREATE TABLE IF NOT EXISTS kharness_api_sessions (
		    id        TEXT PRIMARY KEY,
		    agent     TEXT NOT NULL,
		    actor     JSONB NOT NULL,
		    modes     JSONB,
		    data      JSONB,
		    opened_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)`); err != nil {
		return err
	}
	var agentsTable bool
	if err := db.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema = current_schema() AND table_name = 'kharness_agents')`).
		Scan(&agentsTable); err != nil {
		return err
	}
	if !agentsTable {
		return nil
	}
	return addSessionsAgentFK(ctx, db)
}

// addSessionsAgentFK adds sessions.agent REFERENCES agents(name) ON DELETE
// RESTRICT, unless the constraint already exists.
func addSessionsAgentFK(ctx context.Context, db *sql.DB) error {
	var exists bool
	if err := db.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = $1)`, sessionsAgentFK).Scan(&exists); err != nil {
		return err
	}
	if exists {
		return nil
	}
	_, err := db.ExecContext(ctx,
		`ALTER TABLE kharness_api_sessions ADD CONSTRAINT `+sessionsAgentFK+
			` FOREIGN KEY (agent) REFERENCES kharness_agents(name) ON DELETE RESTRICT`)
	return err
}

// Catalog is the full Postgres catalog: agents and sessions, with the
// sessions->agents FK in place (MigrateCatalog adds it).
type Catalog struct {
	Agents   catalog.AgentStore
	Sessions catalog.SessionStore
}

// NewCatalog returns the Postgres catalog over both tables. It assumes
// MigrateCatalog has run.
func NewCatalog(db *sql.DB) *Catalog {
	return &Catalog{Agents: NewAgentStore(db), Sessions: NewSessionStore(db)}
}

// NewSessionCatalog returns only the Postgres session store, for a database
// that may not have the agents table (no FK then). It assumes
// MigrateSessionCatalog (or MigrateCatalog) has run.
func NewSessionCatalog(db *sql.DB) catalog.SessionStore {
	return NewSessionStore(db)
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

// AgentStore is the catalog.AgentStore on Postgres.
type AgentStore struct {
	db *sql.DB
}

// NewAgentStore returns the Postgres agent store. It assumes MigrateCatalog
// has run.
func NewAgentStore(db *sql.DB) *AgentStore {
	return &AgentStore{db: db}
}

func (c *AgentStore) CreateAgent(ctx context.Context, def common.AgentDefinition) error {
	now := time.Now()
	if def.CreatedAt.IsZero() {
		def.CreatedAt = now
	}
	def.UpdatedAt = now
	cols := catalog.AgentColumns()
	placeholders := make([]string, len(cols))
	for i := range cols {
		placeholders[i] = fmt.Sprintf("$%d", i+1)
	}
	_, err := c.db.ExecContext(ctx,
		`INSERT INTO kharness_agents (`+strings.Join(cols, ", ")+`)
		 VALUES (`+strings.Join(placeholders, ", ")+`)`,
		catalog.AgentValues(def)...)
	return err
}

func (c *AgentStore) scanAgents(ctx context.Context, query string, args ...any) ([]common.AgentDefinition, error) {
	rows, err := c.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	cts, err := rows.ColumnTypes()
	if err != nil {
		return nil, err
	}
	names := make([]string, len(cts))
	types := make([]string, len(cts))
	for i, ct := range cts {
		names[i] = ct.Name()
		types[i] = ct.DatabaseTypeName()
	}
	colTypes := catalog.ColumnsFromTypes(names, types)
	var out []common.AgentDefinition
	for rows.Next() {
		a, err := catalog.ScanAgent(colTypes, rows.Scan, catalog.WithOverflowColumn("data"))
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (c *AgentStore) ListAgents(ctx context.Context) ([]common.AgentDefinition, error) {
	return c.scanAgents(ctx, `SELECT * FROM kharness_agents ORDER BY name`)
}

func (c *AgentStore) GetAgent(ctx context.Context, name string) (*common.AgentDefinition, error) {
	all, err := c.scanAgents(ctx, `SELECT * FROM kharness_agents WHERE name = $1`, name)
	if err != nil {
		return nil, err
	}
	if len(all) == 0 {
		return nil, catalog.ErrNotFound
	}
	return &all[0], nil
}

func (c *AgentStore) UpdateAgent(ctx context.Context, def common.AgentDefinition) error {
	cols := catalog.AgentColumns()
	sets := make([]string, 0, len(cols))
	vals := catalog.AgentValues(def)
	for i, col := range cols {
		if col == "name" || col == "created_at" {
			continue
		}
		sets = append(sets, col+` = $`+fmt.Sprintf("%d", i+1))
	}
	vals = append(vals, def.Name)
	res, err := c.db.ExecContext(ctx,
		`UPDATE kharness_agents SET `+strings.Join(sets, ", ")+` WHERE name = $`+fmt.Sprintf("%d", len(cols)+1),
		vals...)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return catalog.ErrNotFound
	}
	return nil
}

func (c *AgentStore) DeleteAgent(ctx context.Context, name string) error {
	res, err := c.db.ExecContext(ctx, `DELETE FROM kharness_agents WHERE name = $1`, name)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return catalog.ErrNotFound
	}
	return nil
}

// SessionStore is the catalog.SessionStore on Postgres.
type SessionStore struct {
	db *sql.DB
}

// NewSessionStore returns the Postgres session store. It assumes
// MigrateCatalog or MigrateSessionCatalog has run.
func NewSessionStore(db *sql.DB) *SessionStore {
	return &SessionStore{db: db}
}

func (c *SessionStore) CreateSession(ctx context.Context, s catalog.Session) error {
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

func scanSession(s *catalog.Session, actorJSON, modesJSON, data []byte) error {
	if err := json.Unmarshal(actorJSON, &s.Actor); err != nil {
		return err
	}
	if len(modesJSON) > 0 {
		if err := json.Unmarshal(modesJSON, &s.Modes); err != nil {
			return err
		}
	}
	return scanData(data, &s.Data)
}

func (c *SessionStore) ListSessions(ctx context.Context, agent string) ([]catalog.Session, error) {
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

func (c *SessionStore) GetSession(ctx context.Context, id string) (*catalog.Session, error) {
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

func (c *SessionStore) UpdateSession(ctx context.Context, s catalog.Session) error {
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

func (c *SessionStore) DeleteSession(ctx context.Context, id string) error {
	res, err := c.db.ExecContext(ctx, `DELETE FROM kharness_api_sessions WHERE id = $1`, id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return catalog.ErrNotFound
	}
	return nil
}
