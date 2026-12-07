-- P04: PostgreSQL Differential Snapshots (each revision stores diff relative to its base full snapshot)
CREATE TABLE IF NOT EXISTS p04_anchors (
    graph_id        TEXT NOT NULL,
    revision        INT NOT NULL,
    state_hash      TEXT NOT NULL,
    raw_bytes       INT NOT NULL,
    stored_bytes    INT NOT NULL,
    payload         BYTEA NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (graph_id, revision)
);

CREATE TABLE IF NOT EXISTS p04_differentials (
    graph_id         TEXT NOT NULL,
    revision         INT NOT NULL,
    anchor_revision  INT NOT NULL,
    state_hash       TEXT NOT NULL,
    is_noop          BOOLEAN NOT NULL DEFAULT FALSE,
    raw_bytes        INT NOT NULL,
    stored_bytes     INT NOT NULL,
    delta_payload    BYTEA,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (graph_id, revision)
);
CREATE INDEX IF NOT EXISTS ix_p04_diff_time ON p04_differentials (graph_id, created_at DESC);

-- P05: PostgreSQL Incremental Snapshots (base at rev 1 + delta chain R(i-1) -> R(i))
CREATE TABLE IF NOT EXISTS p05_base_snapshots (
    graph_id        TEXT NOT NULL,
    revision        INT NOT NULL,
    state_hash      TEXT NOT NULL,
    raw_bytes       INT NOT NULL,
    stored_bytes    INT NOT NULL,
    payload         BYTEA NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (graph_id, revision)
);

CREATE TABLE IF NOT EXISTS p05_deltas (
    graph_id        TEXT NOT NULL,
    revision        INT NOT NULL,
    base_revision   INT NOT NULL,
    state_hash      TEXT NOT NULL,
    is_noop         BOOLEAN NOT NULL DEFAULT FALSE,
    raw_bytes       INT NOT NULL,
    stored_bytes    INT NOT NULL,
    delta_payload   BYTEA,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (graph_id, revision)
);
CREATE INDEX IF NOT EXISTS ix_p05_deltas_time ON p05_deltas (graph_id, created_at DESC);
