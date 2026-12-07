-- P03: PostgreSQL Relational Temporal Versioning (SCD Type 2 / valid_from_rev..valid_to_rev)
-- Enables direct SQL point, property, and subgraph queries at ANY historical revision without full delta replay.
CREATE TABLE IF NOT EXISTS p03_revisions (
    graph_id        TEXT NOT NULL,
    revision        INT NOT NULL,
    state_hash      TEXT NOT NULL,
    node_count      INT NOT NULL,
    edge_count      INT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (graph_id, revision)
);
CREATE INDEX IF NOT EXISTS ix_p03_revisions_time ON p03_revisions (graph_id, created_at DESC);

CREATE TABLE IF NOT EXISTS p03_nodes_hist (
    graph_id         TEXT NOT NULL,
    node_id          TEXT NOT NULL,
    valid_from_rev   INT NOT NULL,
    valid_to_rev     INT, -- NULL means active at latest revision (half-open interval [valid_from_rev, valid_to_rev))
    name             TEXT NOT NULL,
    type_key         TEXT NOT NULL,
    layer            TEXT NOT NULL,
    parent_id        TEXT,
    properties       JSONB NOT NULL,
    row_hash         TEXT NOT NULL,
    PRIMARY KEY (graph_id, node_id, valid_from_rev)
);
CREATE INDEX IF NOT EXISTS ix_p03_nodes_active ON p03_nodes_hist (graph_id, valid_from_rev, valid_to_rev);
CREATE INDEX IF NOT EXISTS ix_p03_nodes_current ON p03_nodes_hist (graph_id, node_id) WHERE valid_to_rev IS NULL;
CREATE INDEX IF NOT EXISTS ix_p03_nodes_type ON p03_nodes_hist (graph_id, type_key) WHERE valid_to_rev IS NULL;

CREATE TABLE IF NOT EXISTS p03_edges_hist (
    graph_id                TEXT NOT NULL,
    edge_id                 TEXT NOT NULL,
    valid_from_rev          INT NOT NULL,
    valid_to_rev            INT,
    source                  TEXT NOT NULL,
    target                  TEXT NOT NULL,
    rel_type                TEXT NOT NULL,
    propagates_availability BOOLEAN NOT NULL,
    properties              JSONB NOT NULL,
    row_hash                TEXT NOT NULL,
    PRIMARY KEY (graph_id, edge_id, valid_from_rev)
);
CREATE INDEX IF NOT EXISTS ix_p03_edges_active ON p03_edges_hist (graph_id, valid_from_rev, valid_to_rev);
CREATE INDEX IF NOT EXISTS ix_p03_edges_current ON p03_edges_hist (graph_id, edge_id) WHERE valid_to_rev IS NULL;
CREATE INDEX IF NOT EXISTS ix_p03_edges_endpoints ON p03_edges_hist (graph_id, source, target, valid_from_rev, valid_to_rev);
