-- Table: workflows
-- Manages the high-level lifecycle and distributed lease fencing of an agent session.
CREATE TABLE IF NOT EXISTS workflows (
    workflow_id       TEXT    PRIMARY KEY NOT NULL,
    parent_workflow_id TEXT   REFERENCES workflows(workflow_id),
    workflow_name     TEXT    NOT NULL,
    status            TEXT    NOT NULL DEFAULT 'RUNNING'
                             CHECK (status IN ('RUNNING', 'PAUSED', 'COMPLETED', 'FAILED', 'CANCELLED')),
    lease_epoch       INTEGER NOT NULL DEFAULT 0,
    lease_owner       TEXT,
    lease_expires_at  TEXT,
    created_at        TEXT    NOT NULL DEFAULT (datetime('now')),
    updated_at        TEXT    NOT NULL DEFAULT (datetime('now'))
);

-- Table: events
-- The immutable, append-only journal of all deterministic execution steps and state transitions.
CREATE TABLE IF NOT EXISTS events (
    sequence_id    INTEGER PRIMARY KEY AUTOINCREMENT,
    workflow_id    TEXT    NOT NULL REFERENCES workflows(workflow_id),
    step_id        TEXT    NOT NULL,
    event_type     TEXT    NOT NULL
                          CHECK (event_type IN (
                              'STEP_INTENT', 'STEP_STARTED', 'STEP_COMPLETED', 'STEP_FAILED',
                              'WORKFLOW_PAUSED', 'WORKFLOW_CANCELLED'
                          )),
    lease_epoch    INTEGER NOT NULL,
    payload        TEXT,
    attempt        INTEGER NOT NULL DEFAULT 1,
    created_at     TEXT    NOT NULL DEFAULT (datetime('now')),
    UNIQUE (workflow_id, step_id, event_type, attempt)
);

CREATE INDEX IF NOT EXISTS idx_events_workflow_id ON events(workflow_id);
CREATE INDEX IF NOT EXISTS idx_events_step_lookup ON events(workflow_id, step_id);

-- Table: snapshots
-- Periodic compacted state summaries for O(1) time/memory rehydration during recovery.
CREATE TABLE IF NOT EXISTS snapshots (
    workflow_id      TEXT    NOT NULL REFERENCES workflows(workflow_id),
    up_to_sequence   INTEGER NOT NULL,
    state_blob       BLOB    NOT NULL,
    created_at       TEXT    NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (workflow_id, up_to_sequence)
);
