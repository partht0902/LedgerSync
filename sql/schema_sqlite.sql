-- LedgerSync v2.0 - Core Database Schema (SQLite)

CREATE TABLE IF NOT EXISTS raw_delivery (
    delivery_id TEXT PRIMARY KEY,
    source_cluster_id TEXT NOT NULL DEFAULT 'default',
    topic TEXT NOT NULL,
    partition INTEGER NOT NULL,
    "offset" INTEGER NOT NULL,
    kafka_timestamp TEXT NOT NULL,
    received_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    payload_bytes BLOB NOT NULL,
    payload_hash TEXT NOT NULL,
    normalized_hash TEXT,
    disposition TEXT NOT NULL DEFAULT 'PENDING',
    error_message TEXT,
    CONSTRAINT uq_raw_delivery_kafka UNIQUE (source_cluster_id, topic, partition, "offset")
);

CREATE TABLE IF NOT EXISTS processing_work (
    work_id TEXT PRIMARY KEY,
    delivery_id TEXT NOT NULL REFERENCES raw_delivery(delivery_id) ON DELETE CASCADE,
    status TEXT NOT NULL DEFAULT 'PENDING',
    retry_count INTEGER NOT NULL DEFAULT 0,
    max_retries INTEGER NOT NULL DEFAULT 3,
    locked_by TEXT,
    locked_at TEXT,
    error_log TEXT,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_processing_work_delivery UNIQUE (delivery_id)
);

CREATE TABLE IF NOT EXISTS canonical_event (
    canonical_event_id TEXT PRIMARY KEY,
    delivery_id TEXT NOT NULL REFERENCES raw_delivery(delivery_id),
    source_system TEXT NOT NULL,
    event_id TEXT NOT NULL,
    bank_id TEXT NOT NULL,
    channel TEXT NOT NULL,
    txn_ref TEXT NOT NULL,
    operation_id TEXT NOT NULL DEFAULT 'PAYMENT',
    operation_type TEXT NOT NULL DEFAULT 'PAYMENT',
    original_operation_id TEXT,
    source_version INTEGER NOT NULL DEFAULT 1,
    event_type TEXT NOT NULL,
    source_status TEXT NOT NULL,
    canonical_status TEXT NOT NULL,
    amount_minor INTEGER NOT NULL,
    currency TEXT NOT NULL DEFAULT 'INR',
    event_time TEXT NOT NULL,
    produced_at TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_canonical_event_id UNIQUE (source_system, event_id),
    CONSTRAINT uq_canonical_event_version UNIQUE (source_system, bank_id, channel, txn_ref, operation_id, source_version)
);

CREATE TABLE IF NOT EXISTS event_alias (
    alias_id TEXT PRIMARY KEY,
    canonical_event_id TEXT NOT NULL REFERENCES canonical_event(canonical_event_id),
    new_event_id TEXT NOT NULL,
    new_delivery_id TEXT NOT NULL REFERENCES raw_delivery(delivery_id),
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_event_alias UNIQUE (canonical_event_id, new_event_id)
);

CREATE TABLE IF NOT EXISTS event_conflict (
    conflict_id TEXT PRIMARY KEY,
    source_system TEXT NOT NULL,
    event_id TEXT NOT NULL,
    existing_canonical_id TEXT REFERENCES canonical_event(canonical_event_id),
    conflicting_delivery_id TEXT NOT NULL REFERENCES raw_delivery(delivery_id),
    reason TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'UNADJUDICATED',
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS quarantine (
    quarantine_id TEXT PRIMARY KEY,
    delivery_id TEXT NOT NULL REFERENCES raw_delivery(delivery_id),
    error_code TEXT NOT NULL,
    error_details TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS operation_state (
    operation_key TEXT PRIMARY KEY,
    bank_id TEXT NOT NULL,
    channel TEXT NOT NULL,
    txn_ref TEXT NOT NULL,
    operation_id TEXT NOT NULL,
    operation_type TEXT NOT NULL DEFAULT 'PAYMENT',
    original_operation_id TEXT,
    selected_ledger_event_id TEXT REFERENCES canonical_event(canonical_event_id),
    selected_ledger_version INTEGER,
    selected_gateway_event_id TEXT REFERENCES canonical_event(canonical_event_id),
    selected_gateway_version INTEGER,
    match_status TEXT NOT NULL DEFAULT 'PENDING_COUNTERPART',
    primary_reason TEXT,
    all_reasons TEXT, -- JSON array string
    amount_minor INTEGER,
    currency TEXT,
    first_seen_at TEXT NOT NULL,
    pending_since TEXT NOT NULL,
    due_at TEXT NOT NULL,
    current_revision INTEGER NOT NULL DEFAULT 1,
    rules_hash TEXT NOT NULL,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS reconciliation_revision (
    revision_id TEXT PRIMARY KEY,
    operation_key TEXT NOT NULL REFERENCES operation_state(operation_key),
    revision_number INTEGER NOT NULL,
    match_status TEXT NOT NULL,
    primary_reason TEXT,
    all_reasons TEXT, -- JSON array string
    ledger_event_id TEXT REFERENCES canonical_event(canonical_event_id),
    gateway_event_id TEXT REFERENCES canonical_event(canonical_event_id),
    ledger_version INTEGER,
    gateway_version INTEGER,
    input_fingerprint TEXT NOT NULL,
    rules_hash TEXT NOT NULL,
    evaluated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_reconciliation_revision UNIQUE (operation_key, revision_number)
);

CREATE TABLE IF NOT EXISTS exception_case (
    case_id TEXT PRIMARY KEY,
    operation_key TEXT NOT NULL REFERENCES operation_state(operation_key),
    break_type TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'OPEN',
    assignee TEXT,
    opened_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    resolved_at TEXT,
    last_updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_exception_case_op UNIQUE (operation_key)
);

CREATE TABLE IF NOT EXISTS exception_audit (
    audit_id TEXT PRIMARY KEY,
    case_id TEXT NOT NULL REFERENCES exception_case(case_id) ON DELETE CASCADE,
    actor TEXT NOT NULL,
    action TEXT NOT NULL,
    previous_status TEXT,
    new_status TEXT,
    note TEXT,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS export_outbox (
    outbox_id TEXT PRIMARY KEY,
    item_type TEXT NOT NULL,
    item_id TEXT NOT NULL,
    destination TEXT NOT NULL DEFAULT 'S3_PARQUET',
    status TEXT NOT NULL DEFAULT 'PENDING',
    retry_count INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    exported_at TEXT
);

CREATE TABLE IF NOT EXISTS export_manifest (
    manifest_id TEXT PRIMARY KEY,
    object_key TEXT NOT NULL UNIQUE,
    item_count INTEGER NOT NULL,
    sha256_checksum TEXT NOT NULL,
    bytes_size INTEGER NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS reconciliation_run (
    run_id TEXT PRIMARY KEY,
    run_type TEXT NOT NULL DEFAULT 'DAILY_CLOSE',
    business_date TEXT NOT NULL,
    cutoff_time TEXT NOT NULL,
    evaluation_time TEXT NOT NULL,
    rules_hash TEXT NOT NULL,
    kafka_offsets_json TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'IN_PROGRESS',
    dq_passed INTEGER NOT NULL DEFAULT 0,
    summary_counts_json TEXT,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at TEXT
);

CREATE TABLE IF NOT EXISTS report_result (
    report_result_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES reconciliation_run(run_id) ON DELETE CASCADE,
    operation_key TEXT NOT NULL,
    bank_id TEXT NOT NULL,
    channel TEXT NOT NULL,
    txn_ref TEXT NOT NULL,
    operation_id TEXT NOT NULL,
    match_status TEXT NOT NULL,
    primary_reason TEXT,
    ledger_amount_minor INTEGER,
    gateway_amount_minor INTEGER,
    amount_diff_minor INTEGER,
    currency TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT uq_report_result UNIQUE (run_id, operation_key)
);
