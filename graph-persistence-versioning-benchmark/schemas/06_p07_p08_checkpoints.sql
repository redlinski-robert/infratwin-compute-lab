-- P07: PostgreSQL Hybrid Checkpoints + Incremental Deltas (Unpartitioned)
CREATE TABLE IF NOT EXISTS p07_revisions (
    graph_id            TEXT NOT NULL,
    revision            INT NOT NULL,
    org_id              TEXT NOT NULL DEFAULT 'org-001',
    kind                TEXT NOT NULL CHECK (kind IN ('checkpoint', 'delta', 'noop')),
    checkpoint_revision INT NOT NULL,
    state_hash          TEXT NOT NULL,
    raw_bytes           INT NOT NULL,
    stored_bytes        INT NOT NULL,
    node_count          INT NOT NULL,
    edge_count          INT NOT NULL,
    payload             BYTEA,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (graph_id, revision)
);
CREATE INDEX IF NOT EXISTS ix_p07_rev_ckpt ON p07_revisions (graph_id, checkpoint_revision, revision);
CREATE INDEX IF NOT EXISTS ix_p07_rev_time ON p07_revisions (graph_id, created_at DESC);

-- P08: PostgreSQL Hybrid Checkpoints + Deltas WITH Declarative Partitioning
-- Strategy A: HASH(graph_id), 16 partitions (avoids creating 1 partition per graph)
CREATE TABLE IF NOT EXISTS p08_revisions_hash (
    graph_id            TEXT NOT NULL,
    revision            INT NOT NULL,
    org_id              TEXT NOT NULL DEFAULT 'org-001',
    kind                TEXT NOT NULL CHECK (kind IN ('checkpoint', 'delta', 'noop')),
    checkpoint_revision INT NOT NULL,
    state_hash          TEXT NOT NULL,
    raw_bytes           INT NOT NULL,
    stored_bytes        INT NOT NULL,
    node_count          INT NOT NULL,
    edge_count          INT NOT NULL,
    payload             BYTEA,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (graph_id, revision)
) PARTITION BY HASH (graph_id);

DO $$
BEGIN
    FOR i IN 0..15 LOOP
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS p08_revisions_hash_p%s PARTITION OF p08_revisions_hash FOR VALUES WITH (MODULUS 16, REMAINDER %s)',
            lpad(i::text, 2, '0'), i
        );
    END LOOP;
END $$;
CREATE INDEX IF NOT EXISTS ix_p08_hash_ckpt ON p08_revisions_hash (graph_id, checkpoint_revision, revision);

-- Strategy B: RANGE(created_at), monthly / temporal window partitions for Stage VII maintenance comparison
CREATE TABLE IF NOT EXISTS p08_revisions_time (
    graph_id            TEXT NOT NULL,
    revision            INT NOT NULL,
    org_id              TEXT NOT NULL DEFAULT 'org-001',
    kind                TEXT NOT NULL CHECK (kind IN ('checkpoint', 'delta', 'noop')),
    checkpoint_revision INT NOT NULL,
    state_hash          TEXT NOT NULL,
    raw_bytes           INT NOT NULL,
    stored_bytes        INT NOT NULL,
    node_count          INT NOT NULL,
    edge_count          INT NOT NULL,
    payload             BYTEA,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (graph_id, revision, created_at)
) PARTITION BY RANGE (created_at);

CREATE TABLE IF NOT EXISTS p08_revisions_time_2025 PARTITION OF p08_revisions_time
    FOR VALUES FROM ('2025-01-01 00:00:00+00') TO ('2026-01-01 00:00:00+00');
CREATE TABLE IF NOT EXISTS p08_revisions_time_2026_h1 PARTITION OF p08_revisions_time
    FOR VALUES FROM ('2026-01-01 00:00:00+00') TO ('2026-07-01 00:00:00+00');
CREATE TABLE IF NOT EXISTS p08_revisions_time_2026_h2 PARTITION OF p08_revisions_time
    FOR VALUES FROM ('2026-07-01 00:00:00+00') TO ('2027-01-01 00:00:00+00');
CREATE TABLE IF NOT EXISTS p08_revisions_time_2027 PARTITION OF p08_revisions_time
    FOR VALUES FROM ('2027-01-01 00:00:00+00') TO ('2028-01-01 00:00:00+00');
CREATE TABLE IF NOT EXISTS p08_revisions_time_default PARTITION OF p08_revisions_time DEFAULT;

-- Strategy C: HASH(org_id), multi-tenant organization partitioning (8 partitions)
CREATE TABLE IF NOT EXISTS p08_revisions_org (
    org_id              TEXT NOT NULL,
    graph_id            TEXT NOT NULL,
    revision            INT NOT NULL,
    kind                TEXT NOT NULL CHECK (kind IN ('checkpoint', 'delta', 'noop')),
    checkpoint_revision INT NOT NULL,
    state_hash          TEXT NOT NULL,
    raw_bytes           INT NOT NULL,
    stored_bytes        INT NOT NULL,
    node_count          INT NOT NULL,
    edge_count          INT NOT NULL,
    payload             BYTEA,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, graph_id, revision)
) PARTITION BY HASH (org_id);

DO $$
BEGIN
    FOR i IN 0..7 LOOP
        EXECUTE format(
            'CREATE TABLE IF NOT EXISTS p08_revisions_org_p%s PARTITION OF p08_revisions_org FOR VALUES WITH (MODULUS 8, REMAINDER %s)',
            lpad(i::text, 2, '0'), i
        );
    END LOOP;
END $$;
