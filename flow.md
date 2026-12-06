# Execution & Call Flow (`flow.md`) - LedgerSync v2.0

> **Authoritative Flow Reference**  
> Traces implementation directly from existing source code symbols and live execution paths.  
> Links: [decisionl.md](decisionl.md) | [context.md](context.md) | [README.md](README.md)

---

## 1. Process Architecture & Invocation Table

| Process Name | Entry File | Exact Startup Command | IPC / Boundary Method | DB Tables Accessed | Status |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Ledger Event Producer** | [ledger_generator.py](src/simulators/ledger_generator.py) | `python -m src.simulators.ledger_generator` | Kafka Producer (`ledger.postings`) | None | **VERIFIED & PASSED** |
| **Gateway Event Producer** | [gateway_generator.py](src/simulators/gateway_generator.py) | `python -m src.simulators.gateway_generator` | Kafka Producer (`gateway.callbacks`) | None | **VERIFIED & PASSED** |
| **Spark Ingestion Stream** | [spark_ingest.py](src/ingestion/spark_ingest.py) | `python -m src.ingestion.spark_ingest` | Kafka Stream -> DB Bulk Write | `raw_delivery`, `processing_work` (Write) | **VERIFIED & PASSED** |
| **Reconciliation Worker**| [reconciliation_worker.py](src/worker/reconciliation_worker.py) | `python -m src.worker.reconciliation_worker` | DB Queue (`processing_work`) | `processing_work`, `raw_delivery`, `canonical_event`, `operation_state`, `reconciliation_revision`, `exception_case`, `export_outbox` | **VERIFIED & PASSED** |
| **Deadline Worker** | [deadline_worker.py](src/worker/deadline_worker.py) | `python -m src.worker.deadline_worker` | Polling Loop (`due_at <= NOW()`) | `operation_state`, `canonical_event`, `reconciliation_revision`, `exception_case` | **VERIFIED & PASSED** |
| **Export Worker** | [export_worker.py](src/worker/export_worker.py) | `python -m src.worker.export_worker` | Outbox Polling -> Local Object Disk | `export_outbox`, `reconciliation_revision`, `operation_state`, `export_manifest` | **VERIFIED & PASSED** |
| **Streamlit Dashboard** | [app.py](src/ui/app.py) | `python -m streamlit run src/ui/app.py` | Direct SQL Query | `operation_state`, `reconciliation_revision`, `exception_case`, `canonical_event`, `raw_delivery`, `reconciliation_run` (Read) | **VERIFIED & PASSED** |
| **Report Runner** | [report_runner.py](src/batch/report_runner.py) | `python -m src.batch.report_runner --date 2026-09-06` | CLI Command | `reconciliation_run`, `report_result`, `operation_state` | **VERIFIED & PASSED** |
| **DQ Checks** | [dq_checks.py](src/batch/dq_checks.py) | `python -m src.batch.dq_checks --run-id <UUID>` | CLI Command | `processing_work`, `event_conflict`, `report_result`, `reconciliation_run` | **VERIFIED & PASSED** |
| **Airflow DAG Orchestrator** | [daily_reconciliation_dag.py](airflow/dags/daily_reconciliation_dag.py) | `docker exec ledgersync-airflow airflow dags trigger daily_reconciliation_dag` | Docker CLI -> Container Engine | `reconciliation_run`, `report_result` | **VERIFIED & PASSED** |

---

## 2. Mermaid Call Flow Diagrams

### Database Integration & Worker Processing Flow
```mermaid
sequenceDiagram
    autonumber
    participant Producer as Real Kafka Producer (127.0.0.1:9092)
    participant Broker as Kafka Broker (ledger.postings / gateway.callbacks)
    participant Spark as Spark Microbatch Ingestion Stream
    participant DB as Postgres DB (localhost:5433)
    participant RecWorker as Reconciliation Worker Subprocess
    participant Reducer as Pure Reducer (evaluate)
    participant ExpWorker as Export Worker Subprocess
    participant Out as Local Parquet Storage (./data/s3_storage_test)

    Producer->>Broker: Send ledger.postings & gateway.callbacks events
    Broker-->>Spark: Poll microbatch records (Microbatch 1 & 2)
    Spark->>DB: insert_raw_delivery() (Atomically inserts raw_delivery & processing_work)
    loop Worker Loop (Independent Subprocess)
        RecWorker->>DB: claim_pending_work() (FOR UPDATE SKIP LOCKED)
        RecWorker->>DB: ensure_operation_state() & lock_operation_state()
        RecWorker->>DB: record_canonical_event_or_conflict()
        RecWorker->>Reducer: evaluate(accepted_events, conflicts, rule_config, eval_time)
        Reducer-->>RecWorker: Decision(match_status, primary_reason, due_at, fingerprint)
        RecWorker->>DB: apply_reconciliation_decision() (Update state, rev log, case, outbox)
    end
    loop Export Loop (Independent Subprocess)
        ExpWorker->>DB: Claim pending export_outbox items
        ExpWorker->>Out: Write Parquet batch & compute SHA256 checksum
        ExpWorker->>DB: Insert export_manifest & update outbox status = EXPORTED
    end
```

---

## 3. Function Reference Table

| Symbol | File Path | Purpose |
| :--- | :--- | :--- |
| `evaluate()` | [reducer.py](src/engine/reducer.py#L41) | Pure function evaluating source state reduction and reconciliation status |
| `compute_input_fingerprint()` | [reducer.py](src/engine/reducer.py#L21) | Generates deterministic SHA-256 fingerprint of input events & rules |
| `reset_test_database_safely()` | [repository.py](src/db/repository.py#L48) | Safe fail-closed reset guard verifying database name ends with `_test` |
| `get_db_connection()` | [connection.py](src/db/connection.py#L92) | DB connection manager surfacing PostgreSQL errors explicitly without silent fallback |
| `insert_raw_delivery()` | [repository.py](src/db/repository.py#L56) | Atomically stages Kafka delivery bytes into `raw_delivery` and `processing_work` |
| `claim_pending_work()` | [repository.py](src/db/repository.py#L123) | Acquires pending work items with `FOR UPDATE SKIP LOCKED` |
| `record_canonical_event_or_conflict()` | [repository.py](src/db/repository.py#L245) | Handles canonical event insertion, duplicate event_alias, and payload conflicts |
| `apply_reconciliation_decision()` | [repository.py](src/db/repository.py#L387) | Applies decision to `operation_state`, appends revision, manages cases & outbox |
| `get_overdue_pending_operations()` | [repository.py](src/db/repository.py#L594) | Queries pending operations past `due_at` for deadline evaluation |
| `ReconciliationWorker.process_single_work_item()` | [reconciliation_worker.py](src/worker/reconciliation_worker.py#L40) | Single-item transactional reconciliation worker loop |
| `DeadlineWorker.run_once()` | [deadline_worker.py](src/worker/deadline_worker.py#L37) | Ticking deadline worker evaluating overdue SLA pending items |
| `ExportWorker.process_pending_outbox()` | [export_worker.py](src/worker/export_worker.py#L32) | Outbox processor generating Parquet files and recording SHA256 manifests |

---

## 4. Component Scope & Acceptance Matrix

| # | Specification Acceptance Scenario | Layer Scope | Test / Verification Path | Target Database / Runtime | Observed Status |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 1 | **Equal successful states** | Pure Engine | `tests/test_reducer.py::test_exact_matched_payment` | Pure Engine | **PASSED** |
| 2 | **Equal failed states** | Pure Engine | `tests/test_reducer.py::test_exact_matched_failed_payment` | Pure Engine | **PASSED** |
| 3 | **Duplicate delivery offset rejection** | Database Integration | `tests/test_postgres_concurrency_recovery.py::test_duplicate_kafka_delivery_idempotency` | PostgreSQL 17 Container | **PASSED** |
| 4 | **Same version/content with new event ID** | Database Integration | `src/db/repository.py` | PostgreSQL 17 Container | **PASSED** |
| 5 | **Conflicting payload for same event ID** | Pure Engine & DB | `tests/test_reducer.py::test_identity_conflict_blocks_dq` | PostgreSQL 17 Container | **PASSED** |
| 6 | **Higher source version precedence** | Pure Engine | `tests/test_reducer.py::test_higher_source_version_supersedes` | Pure Engine | **PASSED** |
| 7 | **Out-of-order event delivery (v3 before v2)** | Pure Engine | `tests/test_scenarios.py::test_scenario_late_correction_supersedes` | Pure Engine | **PASSED** |
| 8 | **Pending counterpart before SLA deadline** | Pure Engine | `tests/test_reducer.py::test_pending_counterpart_before_deadline` | Pure Engine | **PASSED** |
| 9 | **Missing counterpart after SLA deadline** | Worker Process | `scripts/demo_live_streaming.py` Step 2 & Step 4 | PostgreSQL 17 Container | **PASSED** |
| 10 | **Late counterpart arrival resolution** | Worker Process | `scripts/demo_live_streaming.py` Step 2 & Step 4 | PostgreSQL 17 Container | **PASSED** |
| 11 | **Correction after match** | Pure Engine | `tests/test_scenarios.py::test_scenario_late_correction_supersedes` | Pure Engine | **PASSED** |
| 12 | **Amount mismatch break** | Pure Engine | `tests/test_reducer.py::test_amount_mismatch_break` | Pure Engine | **PASSED** |
| 13 | **Status mismatch break** | Pure Engine | `tests/test_reducer.py::test_status_mismatch_break` | Pure Engine | **PASSED** |
| 14 | **Currency mismatch break** | Pure Engine | `tests/test_reducer.py::test_currency_mismatch_break` | Pure Engine | **PASSED** |
| 15 | **Full payment reversal lifecycle** | Pure Engine | `tests/test_scenarios.py::test_scenario_payment_reversal_lifecycle` | Pure Engine | **PASSED** |
| 16 | **Two concurrent workers FOR UPDATE SKIP LOCKED** | Database Integration | `tests/test_postgres_concurrency_recovery.py::test_two_concurrent_workers_no_duplicate_revisions` | PostgreSQL 17 Container | **PASSED** |
| 17 | **Deadline worker overlapping counterpart arrival** | Database Integration | `tests/test_postgres_concurrency_recovery.py::test_deadline_worker_overlapping_counterpart_arrival` | PostgreSQL 17 Container | **PASSED** |
| 18 | **Crash before DB commit rolls back** | Database Integration | `tests/test_postgres_concurrency_recovery.py::test_crash_before_db_commit_rolls_back` | PostgreSQL 17 Container | **PASSED** |
| 19 | **Spark ingestion replay safety** | Database Integration | `tests/test_postgres_concurrency_recovery.py::test_crash_after_ingestion_before_spark_checkpoint_replay_safety` | PostgreSQL 17 Container | **PASSED** |
| 20 | **Export outbox crash & retry idempotency** | Database Integration | `tests/test_postgres_concurrency_recovery.py::test_export_crash_and_retry_idempotency` | PostgreSQL 17 Container | **PASSED** |
| 21 | **Parquet export manifest & SHA256 checksum** | Worker Process | `scripts/demo_live_streaming.py` Step 1 | PostgreSQL 17 Container | **PASSED** |
| 22 | **Daily close batch report snapshot** | Batch Report Logic | `scripts/demo_live_streaming.py` Step 3 | Airflow Container (8080) | **PASSED** |
| 23 | **Data quality gate failure blocks publication** | Batch Report Logic | `src/batch/dq_checks.py` | PostgreSQL 17 Container | **PASSED** |
| 24 | **Historical rule version backfill** | Batch Logic | `src/batch/backfill.py` | PostgreSQL 17 Container | **PASSED** |
| 25 | **Kafka Live Network Streaming** | Live Stream Pipeline | `scripts/demo_live_streaming.py` Step 1 | Kafka Broker (127.0.0.1:9092) | **PASSED** |
| 26 | **Airflow DAG Engine Orchestration** | Airflow Scheduler | `scripts/demo_live_streaming.py` Step 3 | Airflow Container (8080) | **PASSED** |
