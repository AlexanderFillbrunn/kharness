-- The event log: the source of truth. One row per event, appended in a
-- transaction that also advances the session's seq counter, so a batch is
-- all or none and seqs never skip.
CREATE TABLE IF NOT EXISTS kharness_sessions (
    session_id TEXT PRIMARY KEY,
    agent_id   TEXT NOT NULL,
    actor      JSONB NOT NULL,
    last_seq   BIGINT NOT NULL DEFAULT 0,
    opened_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS kharness_events (
    session_id     TEXT NOT NULL REFERENCES kharness_sessions(session_id) ON DELETE CASCADE,
    seq            BIGINT NOT NULL,
    raw            JSONB NOT NULL,
    type           TEXT NOT NULL,
    correlation_id TEXT,
    causation_id   TEXT,
    -- external_ref is the runner-assigned ID recorded by an
    -- ASYNC_TASK_LAUNCH_RESULT event; the webhook ingress resolves it to a
    -- task. Indexed for that lookup, not for anything else.
    external_ref   TEXT,
    PRIMARY KEY (session_id, seq)
);

CREATE INDEX IF NOT EXISTS kharness_events_type_causation
    ON kharness_events (type, causation_id);
CREATE INDEX IF NOT EXISTS kharness_events_external_ref
    ON kharness_events (external_ref) WHERE external_ref IS NOT NULL;

-- Snapshots: a fold of a session's log at last_seq. Not a log entry; replaced
-- by the next one, never folded.
CREATE TABLE IF NOT EXISTS kharness_snapshots (
    session_id TEXT PRIMARY KEY REFERENCES kharness_sessions(session_id) ON DELETE CASCADE,
    last_seq   BIGINT NOT NULL,
    saved_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    fold       JSONB NOT NULL
);
