-- P09: PostgreSQL + Cold Object Storage Tiering (local compressed store or S3-compatible Silo/MinIO)
CREATE TABLE IF NOT EXISTS p09_revisions (
    graph_id            TEXT NOT NULL,
    revision            INT NOT NULL,
    kind                TEXT NOT NULL CHECK (kind IN ('checkpoint', 'delta', 'noop')),
    checkpoint_revision INT NOT NULL,
    storage_tier        TEXT NOT NULL DEFAULT 'hot_pg' CHECK (storage_tier IN ('hot_pg', 'cold_local', 'cold_s3')),
    object_key          TEXT,
    object_sha256       TEXT,
    state_hash          TEXT NOT NULL,
    raw_bytes           INT NOT NULL,
    stored_bytes        INT NOT NULL,
    payload             BYTEA,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    archived_at         TIMESTAMPTZ,
    PRIMARY KEY (graph_id, revision)
);
CREATE INDEX IF NOT EXISTS ix_p09_tier ON p09_revisions (graph_id, storage_tier, revision);

-- P10: PostgreSQL + Neo4j Reference Architecture (mirrors real InfraTwin Studio)
-- PostgreSQL is source of truth (current components/relationships + JSONB snapshots + transactional outbox).
-- Neo4j holds ONLY latest projected graph (no historical versioning in Neo4j).
CREATE TABLE IF NOT EXISTS p10_components (
    graph_id        TEXT NOT NULL,
    id              TEXT NOT NULL,
    name            TEXT NOT NULL,
    type_key        TEXT NOT NULL,
    layer           TEXT NOT NULL,
    parent_id       TEXT,
    properties      JSONB NOT NULL,
    PRIMARY KEY (graph_id, id)
);
CREATE INDEX IF NOT EXISTS ix_p10_comp_parent ON p10_components (graph_id, parent_id);

CREATE TABLE IF NOT EXISTS p10_relationships (
    graph_id                TEXT NOT NULL,
    id                      TEXT NOT NULL,
    source                  TEXT NOT NULL,
    target                  TEXT NOT NULL,
    rel_type                TEXT NOT NULL,
    propagates_availability BOOLEAN NOT NULL,
    properties              JSONB NOT NULL,
    PRIMARY KEY (graph_id, id)
);
CREATE INDEX IF NOT EXISTS ix_p10_rel_endpoints ON p10_relationships (graph_id, source, target);

CREATE TABLE IF NOT EXISTS p10_snapshots (
    graph_id        TEXT NOT NULL,
    revision        INT NOT NULL,
    state_hash      TEXT NOT NULL,
    node_count      INT NOT NULL,
    edge_count      INT NOT NULL,
    payload         JSONB NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (graph_id, revision)
);

CREATE TABLE IF NOT EXISTS p10_outbox (
    id              BIGSERIAL PRIMARY KEY,
    graph_id        TEXT NOT NULL,
    revision        INT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'pending',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    processed_at    TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS ix_p10_outbox_pending ON p10_outbox (graph_id, revision) WHERE status = 'pending';

-- P11: PostgreSQL Content-Addressed Deduplicated Snapshots (CAS)
CREATE TABLE IF NOT EXISTS p11_cas_blobs (
    content_hash    TEXT PRIMARY KEY,
    entity_kind     TEXT NOT NULL CHECK (entity_kind IN ('node', 'edge', 'chunk')),
    raw_bytes       INT NOT NULL,
    stored_bytes    INT NOT NULL,
    payload         BYTEA NOT NULL,
    ref_count       INT NOT NULL DEFAULT 1,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS p11_manifests (
    graph_id        TEXT NOT NULL,
    revision        INT NOT NULL,
    state_hash      TEXT NOT NULL,
    node_count      INT NOT NULL,
    edge_count      INT NOT NULL,
    is_noop         BOOLEAN NOT NULL DEFAULT FALSE,
    manifest_bytes  BYTEA NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (graph_id, revision)
);
CREATE INDEX IF NOT EXISTS ix_p11_manifests_time ON p11_manifests (graph_id, created_at DESC);

-- P12: PostgreSQL Adaptive Checkpoints + Incremental Deltas
CREATE TABLE IF NOT EXISTS p12_revisions (
    graph_id            TEXT NOT NULL,
    revision            INT NOT NULL,
    kind                TEXT NOT NULL CHECK (kind IN ('checkpoint', 'delta', 'noop')),
    checkpoint_revision INT NOT NULL,
    trigger_reason      TEXT NOT NULL DEFAULT 'delta',
    chain_len           INT NOT NULL DEFAULT 0,
    cum_delta_bytes     BIGINT NOT NULL DEFAULT 0,
    state_hash          TEXT NOT NULL,
    raw_bytes           INT NOT NULL,
    stored_bytes        INT NOT NULL,
    node_count          INT NOT NULL,
    edge_count          INT NOT NULL,
    payload             BYTEA,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (graph_id, revision)
);
CREATE INDEX IF NOT EXISTS ix_p12_rev_ckpt ON p12_revisions (graph_id, checkpoint_revision, revision);
CREATE INDEX IF NOT EXISTS ix_p12_rev_time ON p12_revisions (graph_id, created_at DESC);
