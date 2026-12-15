CREATE TABLE kt_schema (singleton BOOLEAN PRIMARY KEY CHECK (singleton), digest BYTEA NOT NULL);

CREATE TABLE kt_volume_store (
    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    store_id TEXT NOT NULL CHECK (store_id <> '')
);

CREATE TABLE kt_templates (
    template_id        TEXT PRIMARY KEY,
    tenant_id          TEXT NOT NULL CHECK (tenant_id <> ''),
    build              JSONB,
    details            JSONB NOT NULL,
    name               TEXT NOT NULL,
    base_image         TEXT NOT NULL,
    warmup_script      TEXT NOT NULL DEFAULT '',
    tier               TEXT NOT NULL DEFAULT 'default',
    pin_in_l1_tmpfs    BOOLEAN NOT NULL DEFAULT TRUE,
    phase              TEXT NOT NULL,
    golden_snapshot_id TEXT NOT NULL DEFAULT '',
    status_message     TEXT NOT NULL DEFAULT '',
    created_at         TIMESTAMPTZ NOT NULL,
    updated_at         TIMESTAMPTZ NOT NULL
);

CREATE TABLE kt_snapshot_claims (
    snapshot_id TEXT PRIMARY KEY,
    capture_key BYTEA NOT NULL,
    published BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE kt_snapshots (
    snapshot_id        TEXT PRIMARY KEY REFERENCES kt_snapshot_claims(snapshot_id),
    tenant_id          TEXT NOT NULL CHECK (tenant_id <> ''),
    source_execution_id BIGINT NOT NULL CHECK (source_execution_id > 0),
    carrier_tier       TEXT NOT NULL CHECK (carrier_tier <> ''),
    manifest_digest    TEXT NOT NULL CHECK (manifest_digest ~ '^[0-9a-f]{64}$'),
    egress_policy      JSONB,
    kind               TEXT NOT NULL,
    template_id        TEXT NOT NULL DEFAULT '',
    source_sandbox_id  TEXT NOT NULL CHECK (source_sandbox_id <> ''),
    parent_snapshot_id TEXT NOT NULL DEFAULT '',
    base_image         TEXT NOT NULL,
    manifest_uri       TEXT NOT NULL,
    origin_node_id     TEXT NOT NULL,
    origin_peer_addr   TEXT NOT NULL DEFAULT '',
    total_memory_bytes BIGINT NOT NULL DEFAULT 0,
    dirty_memory_bytes BIGINT NOT NULL DEFAULT 0,
    dirty_chunks       INT NOT NULL DEFAULT 0,
    reused_chunks      INT NOT NULL DEFAULT 0,
    superseded         BOOLEAN NOT NULL DEFAULT FALSE,
    bootstrap_token    TEXT NOT NULL DEFAULT '',
    fingerprint_json   JSONB NOT NULL,
    created_at         TIMESTAMPTZ NOT NULL
);

CREATE TABLE kt_sandboxes (
    sandbox_id            TEXT PRIMARY KEY,
    payload_json          JSONB NOT NULL CHECK (COALESCE(jsonb_typeof(payload_json->'tenantId') = 'string' AND length(payload_json->>'tenantId') > 0, false)),
    state                 TEXT NOT NULL,
    active_snapshot_id    TEXT NOT NULL DEFAULT '',
    updated_at            TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_kt_pending_suspend_name ON kt_sandboxes ((payload_json->>'pendingSnapshotId'))
    WHERE payload_json ? 'pendingSnapshotId';
CREATE INDEX idx_kt_pending_fork_name ON kt_sandboxes ((payload_json->'pendingFork'->>'snapshotId'))
    WHERE payload_json ? 'pendingFork';
CREATE INDEX idx_kt_template_build_snapshot ON kt_templates ((build->>'snapshotId'))
    WHERE build IS NOT NULL;

CREATE TABLE kt_sandbox_delete_receipts (
    sandbox_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL CHECK (tenant_id <> ''),
    expires_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (sandbox_id, tenant_id)
);
CREATE INDEX idx_kt_sandbox_delete_expiry ON kt_sandbox_delete_receipts(expires_at);

CREATE TABLE kt_fork_events (
    operation_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL CHECK (tenant_id <> ''),
    child_ids TEXT[] NOT NULL
);

CREATE TABLE kt_fork_receipts (
    source_id TEXT NOT NULL REFERENCES kt_sandboxes(sandbox_id) ON DELETE CASCADE,
    request_key TEXT NOT NULL,
    receipt JSONB NOT NULL,
    PRIMARY KEY (source_id, request_key)
);

CREATE TABLE kt_volumes (
    volume_id  TEXT PRIMARY KEY,
    storage_id TEXT NOT NULL UNIQUE CHECK (storage_id <> ''),
    tenant_id  TEXT NOT NULL CHECK (tenant_id <> ''),
    payload_json JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE kt_webhooks (
    webhook_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL CHECK (tenant_id <> ''),
    url TEXT NOT NULL,
    events_json JSONB NOT NULL,
    secret TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_kt_webhooks_tenant ON kt_webhooks(tenant_id);
CREATE TABLE kt_webhook_deliveries (
    webhook_id TEXT NOT NULL REFERENCES kt_webhooks(webhook_id) ON DELETE CASCADE,
    event_id TEXT NOT NULL,
    payload BYTEA NOT NULL,
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    generation BIGINT NOT NULL DEFAULT 0,
    failures INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (webhook_id, event_id)
);
CREATE INDEX idx_kt_webhook_deliveries_due ON kt_webhook_deliveries(available_at);

CREATE UNIQUE INDEX idx_kt_sandboxes_create_key
ON kt_sandboxes ((payload_json->>'createKey')) WHERE payload_json ? 'createKey';
CREATE INDEX idx_kt_sandboxes_tenant_page ON kt_sandboxes
((payload_json->>'tenantId'), sandbox_id COLLATE "C");
CREATE INDEX idx_kt_sandboxes_state ON kt_sandboxes(state);
CREATE INDEX idx_kt_snapshots_superseded ON kt_snapshots(superseded);
