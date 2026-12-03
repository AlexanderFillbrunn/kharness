-- The catalog: agent definitions and sessions. The event log (schema.sql)
-- stays FK-free towards this; the sessions->agents FK is added separately by
-- MigrateCatalog/MigrateSessionCatalog, guarded on pg_constraint, so a
-- sessions-only deployment on a database without the agents table works.
CREATE TABLE IF NOT EXISTS kharness_agents (
    name          TEXT PRIMARY KEY,
    description   TEXT NOT NULL DEFAULT '',
    system_prompt TEXT NOT NULL DEFAULT '',
    config        JSONB,
    data          JSONB,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS kharness_api_sessions (
    id        TEXT PRIMARY KEY,
    agent     TEXT NOT NULL,
    actor     JSONB NOT NULL,
    modes     JSONB,
    data      JSONB,
    opened_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
