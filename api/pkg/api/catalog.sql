-- The API's own records: agent definitions and sessions. The event log itself
-- is kharness_events, owned by postgresinfra.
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
    agent     TEXT NOT NULL REFERENCES kharness_agents(name),
    actor     JSONB NOT NULL,
    modes     JSONB,
    data      JSONB,
    opened_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
