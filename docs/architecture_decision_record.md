# Architecture Decision Record (ADR) - LedgerSync v2.0

**Status**: Accepted  
**Date**: 2026-09-06  

---

## ADR 001: Postgres as Operational Authority & Spark for Ingestion
* **Context**: Traditional stream-stream outer joins in Spark Structured Streaming rely heavily on watermarking. Late-arriving callbacks outside the watermark window or subsequent business corrections result in lost records or duplicate outer join emissions.
* **Decision**: Postgres serves as the authoritative operational store for source events, current operation states, revision history, exception cases, and export outboxes. Spark Structured Streaming is used strictly for high-throughput, at-least-once ingestion into the Postgres `raw_delivery` queue.
* **Consequences**: Deterministic state reduction, exact historical auditability, zero watermark data drops, and straightforward exception management.

---

## ADR 002: Business Reconciliation Key & Grain
* **Context**: Reconciling payments requires a stable business identity across systems that may process requests at slightly different wall-clock times or dates.
* **Decision**: The business reconciliation key is composite:
  `reconciliation_key = (bank_id, channel, txn_ref, operation_id)`
  * `operation_id = PAYMENT` for initial transactions.
  * `operation_id = REVERSAL` for reversal transactions (linked to the original payment via `original_operation_id`).
  * `event_date` is NOT part of the reconciliation key (prevents midnight boundary mismatches).

---

## ADR 003: Integer Minor Unit Monetary Representation
* **Context**: Floating-point numbers introduce rounding errors and binary representation artifacts during aggregation and financial comparisons.
* **Decision**: All financial amounts are stored and evaluated strictly as 64-bit signed integers representing minor currency units (e.g. INR 1,250.00 is stored as `125000` paise). Float amounts are rejected at boundary validation. Currency unit mismatch is classified as `CURRENCY_MISMATCH`.

---

## ADR 004: Identity Distinction & Deduplication Hierarchy
* **Context**: Producer retries and network duplicate deliveries can assign new event IDs to identical business states, or repeat old event IDs.
* **Decision**: Three distinct identity tiers are maintained:
  1. **Delivery Identity**: `(source_cluster_id, topic, partition, offset)` - tracked in `raw_delivery`.
  2. **Event Identity**: `(source_system, event_id)` - tracked in `canonical_event`.
  3. **Business Version**: `(source_system, reconciliation_key, source_version)` - tracked in `canonical_event` and `event_alias`.
* **Rules**:
  * Exact delivery retry: Ignored idempotently (`processing_work` completed).
  * Duplicate event ID with identical payload: Recorded in `event_alias`.
  * Reuse of event ID with conflicting content: Quarantined as `event_conflict`.

---

## ADR 005: Pure Reducer Engine & State Reduction
* **Context**: State classification logic must be identical whether executed in real-time by worker processes, periodically by deadline workers, or in batch by historical backfills.
* **Decision**: Reconciliation matching is implemented as a pure, side-effect-free function:
  `evaluate(accepted_events, validation_conflicts, rule_config, evaluation_time) -> decision`
* **Version Precedence**: The highest `source_version` for a given source system and operation is selected as active state. Older versions are retained for historical audit.

---

## ADR 006: Deadline Worker & Explicit Clock
* **Context**: Stream-stream joins cannot detect missing counterparts when streams are idle without watermark progression.
* **Decision**: Operations store explicit timestamps: `pending_since` and `due_at`. A background `DeadlineWorker` queries overdue operations using `SELECT FOR UPDATE SKIP LOCKED` and triggers break classifications (e.g. `MISSING_GATEWAY`, `MISSING_LEDGER`) when `evaluation_time >= due_at`.

---

## ADR 007: Transactional Outbox Pattern for Object Exports
* **Context**: Writing directly to S3 / Parquet inside a database transaction causes partial failure inconsistencies if database commits succeed but network writes fail.
* **Decision**: Operational updates insert outbox records into `export_outbox` within the same database transaction. An asynchronous `ExportWorker` reads outbox items, constructs Parquet files, writes to local object storage, verifies checksums, and updates `export_manifest`.
