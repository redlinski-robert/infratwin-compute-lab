-- Common extensions and shared metadata catalog for GRAPH-BENCH-02
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;

-- Variant-isolated graph registry table (supports branching/cloning, optimistic CAS revision, org/project multi-tenancy)
CREATE TABLE IF NOT EXISTS gb02_graphs (
    variant_id       TEXT NOT NULL,
    graph_id         TEXT NOT NULL,
    org_id           TEXT NOT NULL DEFAULT 'org-001',
    project_id       TEXT NOT NULL DEFAULT 'proj-001',
    name             TEXT NOT NULL,
    current_revision INT NOT NULL DEFAULT 0,
    graph_revision   INT NOT NULL DEFAULT -1,
    latest_hash      TEXT NOT NULL DEFAULT '',
    parent_graph_id  TEXT,
    branched_from_rev INT,
    node_count       INT NOT NULL DEFAULT 0,
    edge_count       INT NOT NULL DEFAULT 0,
    metadata         JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (variant_id, graph_id)
);

CREATE INDEX IF NOT EXISTS ix_gb02_graphs_org ON gb02_graphs (variant_id, org_id, project_id);
CREATE INDEX IF NOT EXISTS ix_gb02_graphs_updated ON gb02_graphs (variant_id, updated_at DESC);
