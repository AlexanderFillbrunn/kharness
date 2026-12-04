-- stays FK-free towards this; the sessions->agents FK is added separately by
-- MigrateCatalog/MigrateSessionCatalog, guarded on pg_constraint, so a
-- sessions-only deployment on a database without the agents table works.
-- One column per AgentDefinition field; model is a plain "<source>/<name>"
-- string so a models table can later be introduced as a TEXT FK.
CREATE TABLE IF NOT EXISTS kharness_agents (
    name          TEXT PRIMARY KEY,
    description   TEXT NOT NULL DEFAULT '',
    system_prompt TEXT NOT NULL DEFAULT '',
    model         TEXT NOT NULL,
    tools         JSONB NOT NULL DEFAULT '[]',
    skills        JSONB NOT NULL DEFAULT '[]',
    tasks         JSONB NOT NULL DEFAULT '[]',
    interrupts    JSONB NOT NULL DEFAULT '[]',
    compaction    JSONB NOT NULL DEFAULT '{}',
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
