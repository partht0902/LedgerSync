-- LedgerSync v2.0 - Core Database Schema (PostgreSQL)

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- 1. Raw Kafka Delivery Log (Idempotent Ingestion Target)
CREATE TABLE IF NOT EXISTS raw_delivery (
    delivery_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    source_cluster_id VARCHAR(64) NOT NULL DEFAULT 'default',
    topic VARCHAR(128) NOT NULL,
    partition INT NOT NULL,
    "offset" BIGINT NOT NULL,
    kafka_timestamp TIMESTAMPTZ NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    payload_bytes BYTEA NOT NULL,
    payload_hash VARCHAR(64) NOT NULL, -- SHA-256 of payload_bytes
    normalized_hash VARCHAR(64),
    disposition VARCHAR(32) NOT NULL DEFAULT 'PENDING', -- PENDING, PROCESSED, QUARANTINED, DUPLICATE
    error_message TEXT,
    CONSTRAINT uq_raw_delivery_kafka UNIQUE (source_cluster_id, topic, partition, "offset")
);

CREATE INDEX IF NOT EXISTS idx_raw_delivery_disposition ON raw_delivery(disposition);
CREATE INDEX IF NOT EXISTS idx_raw_delivery_received_at ON raw_delivery(received_at);

-- 2. Processing Work Queue
CREATE TABLE IF NOT EXISTS processing_work (
    work_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    delivery_id UUID NOT NULL REFERENCES raw_delivery(delivery_id) ON DELETE CASCADE,
    status VARCHAR(32) NOT NULL DEFAULT 'PENDING', -- PENDING, IN_PROGRESS, COMPLETED, FAILED
    retry_count INT NOT NULL DEFAULT 0,
    max_retries INT NOT NULL DEFAULT 3,
    locked_by VARCHAR(64),
    locked_at TIMESTAMPTZ,
    error_log TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_processing_work_delivery UNIQUE (delivery_id)
);

CREATE INDEX IF NOT EXISTS idx_processing_work_status ON processing_work(status) WHERE status IN ('PENDING', 'IN_PROGRESS');

-- 3. Canonical Accepted Source Events
CREATE TABLE IF NOT EXISTS canonical_event (
    canonical_event_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    delivery_id UUID NOT NULL REFERENCES raw_delivery(delivery_id),
    source_system VARCHAR(32) NOT NULL, -- LEDGER, GATEWAY
    event_id VARCHAR(128) NOT NULL,
    bank_id VARCHAR(64) NOT NULL,
    channel VARCHAR(64) NOT NULL,
    txn_ref VARCHAR(128) NOT NULL,
    operation_id VARCHAR(64) NOT NULL DEFAULT 'PAYMENT',
    operation_type VARCHAR(32) NOT NULL DEFAULT 'PAYMENT', -- PAYMENT, REVERSAL
    original_operation_id VARCHAR(64),
    source_version INT NOT NULL DEFAULT 1,
    event_type VARCHAR(32) NOT NULL,
    source_status VARCHAR(64) NOT NULL,
    canonical_status VARCHAR(32) NOT NULL, -- PENDING, SUCCEEDED, FAILED
    amount_minor BIGINT NOT NULL,
    currency VARCHAR(3) NOT NULL DEFAULT 'INR',
    event_time TIMESTAMPTZ NOT NULL,
    produced_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_canonical_event_id UNIQUE (source_system, event_id),
    CONSTRAINT uq_canonical_event_version UNIQUE (source_system, bank_id, channel, txn_ref, operation_id, source_version)
);

CREATE INDEX IF NOT EXISTS idx_canonical_event_key ON canonical_event(bank_id, channel, txn_ref, operation_id);

-- 4. Event Aliases (Identical business payload delivered under a new event_id)
CREATE TABLE IF NOT EXISTS event_alias (
    alias_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    canonical_event_id UUID NOT NULL REFERENCES canonical_event(canonical_event_id),
    new_event_id VARCHAR(128) NOT NULL,
    new_delivery_id UUID NOT NULL REFERENCES raw_delivery(delivery_id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_event_alias UNIQUE (canonical_event_id, new_event_id)
);

-- 5. Event Conflicts (Identical event_id or version with differing payload content)
CREATE TABLE IF NOT EXISTS event_conflict (
    conflict_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    source_system VARCHAR(32) NOT NULL,
    event_id VARCHAR(128) NOT NULL,
    existing_canonical_id UUID REFERENCES canonical_event(canonical_event_id),
    conflicting_delivery_id UUID NOT NULL REFERENCES raw_delivery(delivery_id),
    reason TEXT NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'UNADJUDICATED', -- UNADJUDICATED, RESOLVED
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 6. Quarantine (Malformed JSON, invalid schemas, or missing critical business keys)
CREATE TABLE IF NOT EXISTS quarantine (
    quarantine_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    delivery_id UUID NOT NULL REFERENCES raw_delivery(delivery_id),
    error_code VARCHAR(64) NOT NULL,
    error_details TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 7. Operation State (Authoritative operational grain for payments and reversals)
CREATE TABLE IF NOT EXISTS operation_state (
    operation_key VARCHAR(256) PRIMARY KEY, -- "bank_id:channel:txn_ref:operation_id"
    bank_id VARCHAR(64) NOT NULL,
    channel VARCHAR(64) NOT NULL,
    txn_ref VARCHAR(128) NOT NULL,
    operation_id VARCHAR(64) NOT NULL,
    operation_type VARCHAR(32) NOT NULL DEFAULT 'PAYMENT',
    original_operation_id VARCHAR(64),
    
    selected_ledger_event_id UUID REFERENCES canonical_event(canonical_event_id),
    selected_ledger_version INT,
    selected_gateway_event_id UUID REFERENCES canonical_event(canonical_event_id),
    selected_gateway_version INT,
    
    match_status VARCHAR(64) NOT NULL DEFAULT 'PENDING_COUNTERPART',
    primary_reason VARCHAR(128),
    all_reasons TEXT[],
    
    amount_minor BIGINT,
    currency VARCHAR(3),
    
    first_seen_at TIMESTAMPTZ NOT NULL,
    pending_since TIMESTAMPTZ NOT NULL,
    due_at TIMESTAMPTZ NOT NULL,
    
    current_revision INT NOT NULL DEFAULT 1,
    rules_hash VARCHAR(64) NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_operation_state_due ON operation_state(due_at) WHERE match_status LIKE 'PENDING%';
CREATE INDEX IF NOT EXISTS idx_operation_state_status ON operation_state(match_status);
CREATE INDEX IF NOT EXISTS idx_operation_state_txn_ref ON operation_state(txn_ref);

-- 8. Reconciliation Revision Log (Immutable decision history for auditing)
CREATE TABLE IF NOT EXISTS reconciliation_revision (
    revision_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    operation_key VARCHAR(256) NOT NULL REFERENCES operation_state(operation_key),
    revision_number INT NOT NULL,
    match_status VARCHAR(64) NOT NULL,
    primary_reason VARCHAR(128),
    all_reasons TEXT[],
    ledger_event_id UUID REFERENCES canonical_event(canonical_event_id),
    gateway_event_id UUID REFERENCES canonical_event(canonical_event_id),
    ledger_version INT,
    gateway_version INT,
    input_fingerprint VARCHAR(64) NOT NULL,
    rules_hash VARCHAR(64) NOT NULL,
    evaluated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_reconciliation_revision UNIQUE (operation_key, revision_number)
);

-- 9. Exception Case Management Queue
CREATE TABLE IF NOT EXISTS exception_case (
    case_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    operation_key VARCHAR(256) NOT NULL REFERENCES operation_state(operation_key),
    break_type VARCHAR(64) NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'OPEN', -- OPEN, ACKNOWLEDGED, RESOLVED, ESCALATED
    assignee VARCHAR(64),
    opened_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    resolved_at TIMESTAMPTZ,
    last_updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Partial unique index ensuring at most one active exception per operation
CREATE UNIQUE INDEX IF NOT EXISTS uq_active_exception ON exception_case(operation_key) WHERE status IN ('OPEN', 'ACKNOWLEDGED', 'ESCALATED');
CREATE INDEX IF NOT EXISTS idx_exception_case_status ON exception_case(status);
CREATE INDEX IF NOT EXISTS idx_exception_case_break_type ON exception_case(break_type);

-- 10. Exception Audit Trail
CREATE TABLE IF NOT EXISTS exception_audit (
    audit_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    case_id UUID NOT NULL REFERENCES exception_case(case_id) ON DELETE CASCADE,
    actor VARCHAR(64) NOT NULL,
    action VARCHAR(64) NOT NULL,
    previous_status VARCHAR(32),
    new_status VARCHAR(32),
    note TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 11. Transactional Export Outbox
CREATE TABLE IF NOT EXISTS export_outbox (
    outbox_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    item_type VARCHAR(64) NOT NULL, -- RECONCILIATION_REVISION, RAW_DELIVERY
    item_id VARCHAR(256) NOT NULL,
    destination VARCHAR(64) NOT NULL DEFAULT 'S3_PARQUET',
    status VARCHAR(32) NOT NULL DEFAULT 'PENDING', -- PENDING, EXPORTED, FAILED
    retry_count INT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    exported_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_export_outbox_pending ON export_outbox(status) WHERE status = 'PENDING';

-- 12. Export Manifests
CREATE TABLE IF NOT EXISTS export_manifest (
    manifest_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    object_key VARCHAR(512) NOT NULL UNIQUE,
    item_count INT NOT NULL,
    sha256_checksum VARCHAR(64) NOT NULL,
    bytes_size BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 13. Daily Reconciliation Batch Runs
CREATE TABLE IF NOT EXISTS reconciliation_run (
    run_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    run_type VARCHAR(32) NOT NULL DEFAULT 'DAILY_CLOSE', -- DAILY_CLOSE, BACKFILL
    business_date DATE NOT NULL,
    cutoff_time TIMESTAMPTZ NOT NULL,
    evaluation_time TIMESTAMPTZ NOT NULL,
    rules_hash VARCHAR(64) NOT NULL,
    kafka_offsets_json TEXT NOT NULL,
    status VARCHAR(32) NOT NULL DEFAULT 'IN_PROGRESS', -- IN_PROGRESS, COMPLETED, FAILED_DQ
    dq_passed BOOLEAN NOT NULL DEFAULT FALSE,
    summary_counts_json TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at TIMESTAMPTZ
);

-- 14. Report Results Snapshot per Batch Run
CREATE TABLE IF NOT EXISTS report_result (
    report_result_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    run_id UUID NOT NULL REFERENCES reconciliation_run(run_id) ON DELETE CASCADE,
    operation_key VARCHAR(256) NOT NULL,
    bank_id VARCHAR(64) NOT NULL,
    channel VARCHAR(64) NOT NULL,
    txn_ref VARCHAR(128) NOT NULL,
    operation_id VARCHAR(64) NOT NULL,
    match_status VARCHAR(64) NOT NULL,
    primary_reason VARCHAR(128),
    ledger_amount_minor BIGINT,
    gateway_amount_minor BIGINT,
    amount_diff_minor BIGINT,
    currency VARCHAR(3) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_report_result UNIQUE (run_id, operation_key)
);
