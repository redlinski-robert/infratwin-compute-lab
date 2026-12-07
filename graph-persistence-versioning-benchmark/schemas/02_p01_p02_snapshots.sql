-- P01: PostgreSQL Full JSONB Snapshots (mirrors current InfraTwin Studio snapshots table)
CREATE TABLE IF NOT EXISTS p01_snapshots (
    graph_id        TEXT NOT NULL,
    revision        INT NOT NULL,
    state_hash      TEXT NOT NULL,
    node_count      INT NOT NULL,
    edge_count      INT NOT NULL,
    is_noop         BOOLEAN NOT NULL DEFAULT FALSE,
    payload         JSONB,
    ref_revision    INT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (graph_id, revision)
);
CREATE INDEX IF NOT EXISTS ix_p01_snapshots_time ON p01_snapshots (graph_id, created_at DESC);

-- P02: PostgreSQL Full Binary Compressed Snapshots (msgpack + zlib stored in BYTEA)
CREATE TABLE IF NOT EXISTS p02_snapshots (
    graph_id        TEXT NOT NULL,
    revision        INT NOT NULL,
    state_hash      TEXT NOT NULL,
    codec           TEXT NOT NULL DEFAULT 'msgpack+zlib',
    raw_bytes       INT NOT NULL,
    stored_bytes    INT NOT NULL,
    node_count      INT NOT NULL,
    edge_count      INT NOT NULL,
    is_noop         BOOLEAN NOT NULL DEFAULT FALSE,
    payload         BYTEA,
    ref_revision    INT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (graph_id, revision)
);
CREATE INDEX IF NOT EXISTS ix_p02_snapshots_time ON p02_snapshots (graph_id, created_at DESC);
