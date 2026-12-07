-- P06: PostgreSQL Append-Only Domain Event Log (Event Sourcing)
-- Distinguishes domain event operations (ADD_NODE, UPDATE_NODE, DELETE_NODE, ADD_EDGE,
-- UPDATE_EDGE, DELETE_EDGE, UPDATE_PROPERTY) from state-diff incremental snapshots (P05).
CREATE TABLE IF NOT EXISTS p06_revisions (
    graph_id        TEXT NOT NULL,
    revision        INT NOT NULL,
    state_hash      TEXT NOT NULL,
    event_count     INT NOT NULL,
    is_noop         BOOLEAN NOT NULL DEFAULT FALSE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (graph_id, revision)
);
CREATE INDEX IF NOT EXISTS ix_p06_rev_time ON p06_revisions (graph_id, created_at DESC);

CREATE TABLE IF NOT EXISTS p06_events (
    event_seq       BIGSERIAL PRIMARY KEY,
    graph_id        TEXT NOT NULL,
    revision        INT NOT NULL,
    event_order     INT NOT NULL,
    event_id        TEXT NOT NULL,
    event_type      TEXT NOT NULL CHECK (
        event_type IN (
            'ADD_NODE', 'UPDATE_NODE', 'DELETE_NODE',
            'ADD_EDGE', 'UPDATE_EDGE', 'DELETE_EDGE',
            'UPDATE_PROPERTY'
        )
    ),
    entity_kind     TEXT NOT NULL CHECK (entity_kind IN ('node', 'edge')),
    entity_id       TEXT NOT NULL,
    payload         JSONB NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (graph_id, event_id)
);
CREATE INDEX IF NOT EXISTS ix_p06_events_graph_rev ON p06_events (graph_id, revision, event_order);
CREATE INDEX IF NOT EXISTS ix_p06_events_entity ON p06_events (graph_id, entity_kind, entity_id, revision);
