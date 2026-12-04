package pginfra

import (
	"context"
	"database/sql"
	"os"
	"testing"

	"fillbrunn.ai/kube-agent/proto/pkg/catalog"
	"fillbrunn.ai/kube-agent/proto/pkg/common"
	"fillbrunn.ai/kube-agent/proto/pkg/users"
)

// The catalog tests run against a real Postgres when DATABASE_URL names one
// (CI sets it); otherwise they skip.
func testDB(t *testing.T) *sql.DB {
	t.Helper()
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func dropCatalog(t *testing.T, db *sql.DB) {
	t.Helper()
	ctx := context.Background()
	// Drop the FK first so either migration order cleans up.
	_, _ = db.ExecContext(ctx, `ALTER TABLE kharness_api_sessions DROP CONSTRAINT IF EXISTS `+sessionsAgentFK)
	_, err := db.ExecContext(ctx, `DROP TABLE IF EXISTS kharness_api_sessions; DROP TABLE IF EXISTS kharness_agents`)
	if err != nil {
		t.Fatalf("drop catalog: %v", err)
	}
}

func TestCatalogRoundTripAndFK(t *testing.T) {
	db := testDB(t)
	dropCatalog(t, db)
	ctx := context.Background()
	if err := MigrateCatalog(ctx, db); err != nil {
		t.Fatalf("MigrateCatalog: %v", err)
	}
	// Idempotent: the pg_constraint guard makes a second run a no-op.
	if err := MigrateCatalog(ctx, db); err != nil {
		t.Fatalf("MigrateCatalog twice: %v", err)
	}

	c := NewCatalog(db)
	def := common.AgentDefinition{Name: "helper", Description: "d", Data: map[string]any{"tier": "gold"}}
	if err := c.Agents.CreateAgent(ctx, def); err != nil {
		t.Fatalf("CreateAgent: %v", err)
	}
	got, err := c.Agents.GetAgent(ctx, "helper")
	if err != nil {
		t.Fatalf("GetAgent: %v", err)
	}
	if got.Data["tier"] != "gold" {
		t.Errorf("Data = %v, want tier=gold", got.Data)
	}

	sess := catalog.Session{ID: "s1", Agent: "helper", Actor: users.Actor{UserID: "alice"}, Data: map[string]any{"plan": "pro"}}
	if err := c.Sessions.CreateSession(ctx, sess); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	gotS, err := c.Sessions.GetSession(ctx, "s1")
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if gotS.Actor.UserID != "alice" || gotS.Data["plan"] != "pro" {
		t.Errorf("session = %+v", gotS)
	}
	if err := c.Sessions.UpdateSession(ctx, catalog.Session{ID: "s1", Agent: "helper", Actor: gotS.Actor, Data: map[string]any{"plan": "enterprise"}}); err != nil {
		t.Fatalf("UpdateSession: %v", err)
	}
	gotS, _ = c.Sessions.GetSession(ctx, "s1")
	if gotS.Data["plan"] != "enterprise" {
		t.Errorf("after update Data = %v", gotS.Data)
	}

	// The FK is present: deleting an agent that has sessions is refused.
	if err := c.Agents.DeleteAgent(ctx, "helper"); err == nil {
		t.Error("DeleteAgent with live sessions was allowed; want FK RESTRICT violation")
	}
	// A session naming an unknown agent is refused.
	if err := c.Sessions.CreateSession(ctx, catalog.Session{ID: "s2", Agent: "ghost"}); err == nil {
		t.Error("CreateSession with unknown agent was allowed; want FK violation")
	}
}

func TestSessionCatalogWithoutAgentsTableHasNoFK(t *testing.T) {
	db := testDB(t)
	dropCatalog(t, db)
	ctx := context.Background()
	if err := MigrateSessionCatalog(ctx, db); err != nil {
		t.Fatalf("MigrateSessionCatalog: %v", err)
	}
	sessions := NewSessionCatalog(db)
	// No agents table exists, so agent is plain TEXT: any name is accepted.
	if err := sessions.CreateSession(ctx, catalog.Session{ID: "s1", Agent: "external-agent"}); err != nil {
		t.Fatalf("CreateSession with unknown agent: %v", err)
	}
	if _, err := sessions.GetSession(ctx, "s1"); err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	var fkExists bool
	if err := db.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = $1)`, sessionsAgentFK).Scan(&fkExists); err != nil {
		t.Fatal(err)
	}
	if fkExists {
		t.Error("FK was added although the agents table does not exist")
	}

	// Migrating the full catalog afterwards adds the FK, guarded. The
	// pre-existing row would violate it, so remove it first: ADD CONSTRAINT
	// validates existing rows and fails loudly on violators.
	if err := sessions.DeleteSession(ctx, "s1"); err != nil {
		t.Fatalf("DeleteSession: %v", err)
	}
	if err := MigrateCatalog(ctx, db); err != nil {
		t.Fatalf("MigrateCatalog after session-only: %v", err)
	}
	if err := db.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = $1)`, sessionsAgentFK).Scan(&fkExists); err != nil {
		t.Fatal(err)
	}
	if !fkExists {
		t.Error("FK missing after MigrateCatalog on a sessions-first database")
	}
}
