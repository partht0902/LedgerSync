# Technical Decision Log (`decisionl.md`) - LedgerSync v2.0

> **Authoritative Decision Reference**  
> This document details the technical and architectural decisions governing LedgerSync v2.0.  
> It incorporates and expands upon the existing [docs/architecture_decision_record.md](docs/architecture_decision_record.md).

---

## Technical Decisions Summary

| Decision ID | Title | Status | Primary Component | Date |
| :--- | :--- | :--- | :--- | :--- |
| **DEC-001** | Postgres Operational Authority with Distributed Spark Ingestion | Accepted | Ingestion & Storage | 2026-09-06 |
| **DEC-002** | Composite Business Key Grain `(bank_id, channel, txn_ref, operation_id)` | Accepted | Engine & Data Model | 2026-09-06 |
| **DEC-003** | Integer Minor Currency Units for Financial Calculations | Accepted | Contracts & Engine | 2026-09-06 |
| **DEC-004** | Three-Tier Identity Distinction & Deduplication Hierarchy | Accepted | Ingestion & Database | 2026-09-06 |
| **DEC-005** | Pure Reducer Function & Highest Source Version Precedence | Accepted | Engine | 2026-09-06 |
| **DEC-006** | Explicit Clock SLA Deadlines & Background Deadline Worker | Accepted | Workers | 2026-09-06 |
| **DEC-007** | Transactional Outbox Pattern for Parquet Object Exports | Accepted | Workers & Export | 2026-09-06 |
| **DEC-008** | Dual Engine Storage Adapter (PostgreSQL Primary & SQLite Lightweight Fallback) | Accepted | Database Layer | 2026-09-06 |
| **DEC-009** | Portable Local PostgreSQL Server Execution (Zero-Cost Host Integration) | Accepted | Infrastructure | 2026-09-06 |
| **DEC-010** | Parquet Export Item-Filtering Bug Fix & Checksum Manifest | Accepted | Export Worker | 2026-09-06 |
| **DEC-011** | Fail-Closed Disposable Test Database Reset Protection (`reset_test_database_safely`) | Accepted | Security & Data Safety | 2026-09-06 |
| **DEC-012** | Generator Exception Throw Handling Fix in Database Connection Pool (`connection.py`) | Accepted | DB Connection Pool | 2026-09-06 |
| **DEC-013** | Multi-Process Full-Stack Verification Runner (`demo_full_stack.py`) | Accepted | Verification Suite | 2026-09-06 |
| **DEC-014** | Explicit PostgreSQL Connection Failure Handling & Mandatory SQLite Scheme | Accepted | DB Connection Pool | 2026-09-07 |
| **DEC-015** | Reproducible System Startup & Volume-Preserving Safe Shutdown Automation | Accepted | Infrastructure Scripts | 2026-09-07 |
| **DEC-016** | Live Kafka Broker, Spark Streaming, Airflow Container & Streamlit UI Integration | Accepted | Full-Stack Integration | 2026-09-07 |
| **DEC-017** | Deep-Dive Transaction Timeline Audit UI & UUID String Formatting | Accepted | UI & Operations | 2026-09-07 |
| **DEC-018** | Atomic Initial Revision Persistence & SLA Deadline Timing Calibration | Accepted | Engine & DB DAO | 2026-09-07 |
| **DEC-019** | Exception Queue Filtering, Batch Report CSV Export & Airflow Container Pipeline Verification | Accepted | Operations UI & Airflow | 2026-09-08 |
| **DEC-020** | Tubik Fintech Visual System UI Redesign & Dark/Light Theme Architecture | Accepted | Operations UI | 2026-09-08 |

---

## Detailed Decision Records

### DEC-001: Postgres Operational Authority with Distributed Spark Ingestion
* **Status**: Accepted
* **Date**: 2026-09-06
* **Problem**: Pure stream-stream outer joins in Spark Structured Streaming rely on stream watermarking. Late-arriving callbacks outside the watermark window or business status corrections result in silent drops or invalid duplicate outer join emissions.
* **Constraints & Evidence**: Spark documentation explicitly states that outer joins drop state when watermarks expire. Financial reconciliation requires zero data loss and historical auditability.
* **Selected Approach**: PostgreSQL serves as the primary authoritative operational store for source events, current operation states, revision history, exception cases, and export outboxes. Spark Structured Streaming stages raw bytes into `raw_delivery` at high speed; Python worker pools execute state reduction in Postgres using pessimistic row locking (`FOR UPDATE SKIP LOCKED`).
* **Affected Files & Functions**:
  - [spark_ingest.py](src/ingestion/spark_ingest.py): `write_batch_to_postgres()`
  - [repository.py](src/db/repository.py): `insert_raw_delivery()`, `claim_pending_work()`
* **Verification**: Verified via `python -m pytest tests/test_postgres_concurrency_recovery.py` and `scripts/demo_e2e.py` on PostgreSQL 16 on `localhost:5432`.

---

### DEC-002: Composite Business Key Grain `(bank_id, channel, txn_ref, operation_id)`
* **Status**: Accepted
* **Date**: 2026-09-06
* **Problem**: Reconciling transactions across banking systems requires a stable business identity. Including event date in the key causes matching failures when a payment crosses midnight UTC.
* **Selected Approach**: Composite key `(bank_id, channel, txn_ref, operation_id)` where `operation_id = PAYMENT` for original payment, `operation_id = REV-01` for reversal.
* **Affected Files & Functions**:
  - [events.py](src/contracts/events.py): `SourceEventPayload`
  - [repository.py](src/db/repository.py): `build_operation_key()`
  - [reducer.py](src/engine/reducer.py): `evaluate()`

---

### DEC-003: Integer Minor Currency Units for Financial Calculations
* **Status**: Accepted
* **Date**: 2026-09-06
* **Selected Approach**: 64-bit Integer Minor Units (`amount_minor`) (e.g. INR 1,250.00 = `125000` paise). Float arithmetic is forbidden.
* **Affected Files & Functions**:
  - [events.py](src/contracts/events.py): `SourceEventPayload.amount_minor`
  - [reducer.py](src/engine/reducer.py): `evaluate()` amount check

---

### DEC-004: Three-Tier Identity Distinction & Deduplication Hierarchy
* **Status**: Accepted
* **Date**: 2026-09-06
* **Selected Approach**:
  1. *Delivery Identity* `(topic, partition, offset)` -> `raw_delivery` table idempotency via `ON CONFLICT DO NOTHING`.
  2. *Event Identity* `(source_system, event_id)` -> `canonical_event` deduplication.
  3. *Business Version* `(source_system, reconciliation_key, source_version)` -> `event_alias` or `event_conflict`.
* **Affected Files**: [repository.py](src/db/repository.py): `record_canonical_event_or_conflict()`

---

### DEC-005: Pure Reducer Function & Highest Source Version Precedence
* **Status**: Accepted
* **Date**: 2026-09-06
* **Selected Approach**: Implement `evaluate()` as a pure function: `evaluate(accepted_events, validation_conflicts, rule_config, evaluation_time) -> Decision`. Version precedence: highest `source_version` for a source system is active state.
* **Affected Files**: [reducer.py](src/engine/reducer.py)

---

### DEC-006: Explicit Clock SLA Deadlines & Background Deadline Worker
* **Status**: Accepted
* **Date**: 2026-09-06
* **Selected Approach**: Store `pending_since` and `due_at` in `operation_state`. Background `DeadlineWorker` queries overdue pending items past `due_at` using `FOR UPDATE SKIP LOCKED`.
* **Affected Files**:
  - [deadline_worker.py](src/worker/deadline_worker.py): `DeadlineWorker.run_once()`
  - [repository.py](src/db/repository.py): `get_overdue_pending_operations()`

---

### DEC-007: Transactional Outbox Pattern for Parquet Object Exports
* **Status**: Accepted
* **Date**: 2026-09-06
* **Selected Approach**: Insert outbox records into `export_outbox` within DB transaction. Asynchronous `ExportWorker` processes outbox items, generates Parquet files in `./data/s3_storage`, computes SHA256 checksums, and updates `export_manifest`.
* **Affected Files**: [export_worker.py](src/worker/export_worker.py): `ExportWorker.process_pending_outbox()`

---

### DEC-008: Dual Engine Storage Adapter (PostgreSQL Primary & SQLite Lightweight Fallback)
* **Status**: Accepted (Rationale Corrected)
* **Date**: 2026-09-06
* **Rationale Clarification**: PostgreSQL 16 is the primary authoritative database for LedgerSync. SQLite is maintained strictly as an optional lightweight local adapter for unit/smoke tests. PostgreSQL 16 runs 100% locally on `localhost:5432` with zero cost (satisfying ₹0 constraint without sacrificing RDBMS features).
* **Affected Files**: [connection.py](src/db/connection.py), [repository.py](src/db/repository.py)

---

### DEC-009: Portable Local PostgreSQL Server Execution (Zero-Cost Host Integration)
* **Status**: Accepted
* **Date**: 2026-09-06
* **Problem**: Running PostgreSQL in Docker on Windows hosts without Docker Desktop service elevation prevented database startup.
* **Selected Approach**: Created `scripts/start_local_postgres.py` using portable 64-bit PostgreSQL 16 binaries in `./pg_dist/pgsql/bin/`. Allows starting PostgreSQL 16 daemon on port 5432 locally without administrator privileges or paid cloud infrastructure.
* **Affected Files**: [start_local_postgres.py](scripts/start_local_postgres.py), [download_pg.py](scripts/download_pg.py)
* **Verification**: Verified via `psycopg.connect('postgresql://postgres@localhost:5432/ledgersync')` and 20 passing pytest integration tests.

---

### DEC-010: Parquet Export Item-Filtering Bug Fix & Checksum Manifest
* **Status**: Accepted
* **Date**: 2026-09-06
* **Problem**: `ExportWorker` previously selected all `reconciliation_revision` rows rather than filtering by claimed outbox item IDs. Also, `psycopg3` UUID type objects caused Pydantic and PostgreSQL query parameter type mismatches.
* **Selected Approach**: Fixed `ExportWorker.process_pending_outbox()` to parse `(operation_key, revision_number)` from outbox items and filter exact rows. Added explicit stringification and `%s::uuid` casts for PostgreSQL queries.
* **Affected Files**: [export_worker.py](src/worker/export_worker.py), [repository.py](src/db/repository.py)
* **Verification**: Verified via `test_postgres_concurrency_recovery.py::test_export_crash_and_retry_idempotency`.

---

### DEC-011: Fail-Closed Disposable Test Database Reset Protection (`reset_test_database_safely`)
* **Status**: Accepted
* **Date**: 2026-09-06
* **Problem**: Automated test suites and integration scripts previously executed `TRUNCATE ... CASCADE` against whatever `DATABASE_URL` was configured, creating severe risk of truncating production or main application databases (`ledgersync`).
* **Selected Approach**: Created `reset_test_database_safely(conn)` helper in [repository.py](src/db/repository.py). Inspects `SELECT current_database()`; if database name does not end with `_test` (e.g. `ledgersync_test`) and `ALLOW_TEST_DB_RESET=true` is not set, it fails closed with a `RuntimeError`.
* **Affected Files**: [repository.py](src/db/repository.py), [demo_e2e.py](scripts/demo_e2e.py), [demo_full_stack.py](scripts/demo_full_stack.py), [test_postgres_concurrency_recovery.py](tests/test_postgres_concurrency_recovery.py)
* **Verification**: Verified via pytest run where attempting to reset `ledgersync` database raised `RuntimeError: SAFETY CHECK FAILED`.

---

### DEC-012: Generator Exception Throw Handling Fix in Database Connection Pool (`connection.py`)
* **Status**: Accepted
* **Date**: 2026-09-06
* **Problem**: `get_db_connection()` wrapped `yield conn` inside a generic `except Exception:` block intended for PostgreSQL fallback connection errors. When an exception occurred within a transaction `with transaction() as conn:`, the generator caught the thrown exception and fell through to SQLite initialization, raising `RuntimeError: generator didn't stop after throw()`.
* **Selected Approach**: Separated `psycopg.connect()` connection establishment from the `yield conn` block in [connection.py](src/db/connection.py), allowing generator exceptions inside transactions to bubble up cleanly without falling through to SQLite.
* **Affected Files**: [connection.py](src/db/connection.py)
* **Verification**: Verified via `python -m pytest tests/` with 20/20 tests passing without generator errors.

---

### DEC-013: Multi-Process Full-Stack Verification Runner (`demo_full_stack.py`)
* **Status**: Accepted
* **Date**: 2026-09-06
* **Problem**: Previous verification relied on single-process in-line function calls rather than independent background worker processes, isolated test databases, and real elapsed wall-clock SLA deadline expiration.
* **Selected Approach**: Created [demo_full_stack.py](scripts/demo_full_stack.py). Spawns independent `ReconciliationWorker`, `DeadlineWorker`, and `ExportWorker` subprocesses via `subprocess.Popen` against `ledgersync_test` DB and isolated export folder `./data/s3_storage_test`. Verifies real wall-clock SLA expiration, late counterpart arrival resolution, outbox exports, and quality gates.
* **Affected Files**: [demo_full_stack.py](scripts/demo_full_stack.py)
* **Verification**: Executed `python scripts/demo_full_stack.py` with 100% verified status across all database and multi-process steps.

---

### DEC-014: Explicit PostgreSQL Connection Failure Handling & Mandatory SQLite Scheme
* **Status**: Accepted
* **Date**: 2026-09-07
* **Problem**: `get_db_connection()` previously caught PostgreSQL connection failures and silently fell back to SQLite, hiding PostgreSQL configuration or connection errors.
* **Selected Approach**: Updated `get_db_connection()` in [connection.py](src/db/connection.py). If `DATABASE_URL` starts with `postgresql://`, connection exceptions surface explicitly to the caller. SQLite is used only if `DATABASE_URL` explicitly starts with `sqlite://`.
* **Affected Files**: [connection.py](src/db/connection.py)
* **Verification**: Verified via `python -m pytest tests/`.

---

### DEC-015: Reproducible System Startup & Volume-Preserving Safe Shutdown Automation
* **Status**: Accepted
* **Date**: 2026-09-07
* **Problem**: System startup relied on machine-specific execution state, while shutdown lacked volume preservation guarantees.
* **Selected Approach**: Created [startup_all.py](scripts/startup_all.py) and [shutdown_all.py](scripts/shutdown_all.py). `startup_all.py` verifies native PostgreSQL 16 server readiness, applies DDL schema, and checks Docker engine status. `shutdown_all.py` stops project-owned processes (`pg_ctl stop`, `docker compose down`) while preserving `./pg_data/`, `./data/checkpoints/`, and `./data/s3_storage/`.
* **Affected Files**: [startup_all.py](scripts/startup_all.py), [shutdown_all.py](scripts/shutdown_all.py), [stop_local_postgres.py](scripts/stop_local_postgres.py), [docker-compose.yml](docker-compose.yml)
* **Verification**: Executed `python scripts/shutdown_all.py` followed by `python scripts/startup_all.py` with 100% verified status.




---

### DEC-016: Live Kafka Broker, Spark Streaming, Airflow Container & Streamlit UI Integration
* **Status**: Accepted
* **Date**: 2026-09-07
* **Problem**: Proving live system integration requires running real Kafka event production, Spark streaming ingestion into PostgreSQL, multi-process worker state transition (instant match, wall-clock SLA expiration, late counterpart resolution), Airflow container DAG execution, and Streamlit dashboard visual reporting without manual mock injections.
* **Selected Approach**:
  - Configured `ledgersync-postgres` container (`postgres:17-alpine`) on host port `5433` (`postgresql://postgres:postgres@localhost:5433/ledgersync` for app / `ledgersync_test` for isolated tests).
  - Executed Kafka event production on topics `ledger.postings` and `gateway.callbacks` on `127.0.0.1:9092` with real broker acknowledgments (`offset=0` for `TXN-LIVE-KAFKA-001`, `offset=1` for `TXN-LIVE-KAFKA-002`).
  - Executed live Spark microbatch streaming ingestion into PostgreSQL `raw_delivery` table (`Microbatch 1`: 3 records, `Microbatch 2`: 1 record).
  - Verified independent background `ReconciliationWorker`, `DeadlineWorker` (5s real wall-clock expiry to `BREAK` / `OPEN`), and `ExportWorker` (Parquet storage generation in `./data/s3_storage_test`).
  - Triggered Airflow container DAG `daily_reconciliation_dag` via `docker exec ledgersync-airflow airflow dags trigger daily_reconciliation_dag` (Recorded Run ID: `manual__2026-09-07T10:21:27+00:00`).
  - Synchronized verified transactions to main database `ledgersync` and launched Streamlit UI dashboard on `http://localhost:8501`.
* **Affected Files**:
  - [docker-compose.yml](docker-compose.yml)
  - [demo_live_streaming.py](scripts/demo_live_streaming.py)
  - [spark_ingest.py](src/ingestion/spark_ingest.py)
  - [sync_to_main_db.py](scripts/sync_to_main_db.py)
  - [app.py](src/ui/app.py)
* **Verification**: 100% successful end-to-end execution of `scripts/demo_live_streaming.py` and Streamlit HTTP 200 verification on `http://localhost:8501`.

---

### DEC-017: Deep-Dive Transaction Timeline Audit UI & UUID String Formatting
* **Status**: Accepted
* **Date**: 2026-09-07
* **Problem**: The Transaction Timeline page in Streamlit previously displayed only a single wide `operation_state` table row. PyArrow / Streamlit rendered Python `uuid.UUID` objects as binary/numeric JSON-like objects.
* **Selected Approach**:
  - Enhanced `fetch_db_data()` in [app.py](src/ui/app.py) to map `uuid.UUID` objects to readable hex string representations (`str(v)`), eliminating raw numeric object artifacts.
  - Redesigned Transaction Timeline page into 4 comprehensive audit sections:
    1. **Current Reconciliation Status**: Status badge, operation key, metrics, primary decision reason, and SLA timestamps.
    2. **Reconciliation Revision Log**: Chronological history of all decision revisions (`ORDER BY revision_number ASC`), preserving initial state creation (`Rev 1: PENDING_COUNTERPART`) alongside stored revisions (`Rev 2: BREAK / Missing Gateway counterpart past SLA window`, `Rev 3: MATCHED / Both systems reported SUCCEEDED...`).
    3. **Related Exception History**: Detailed view of exception cases, opened timestamps (SLA deadline expiry), resolution timestamps (late counterpart arrival), and workflow statuses.
    4. **Referenced Evidence**: Side-by-side Ledger system and Gateway switch canonical events, event versions, source statuses, canonical statuses, and raw Kafka delivery metadata (`topic`, `partition`, `offset`, `delivery_id`).
* **Affected Files**: [app.py](src/ui/app.py)
* **Verification**: Verified via Streamlit UI HTTP 200 server check on `http://localhost:8501` and Python module import verification.

---

### DEC-018: Atomic Initial Revision Persistence & SLA Deadline Timing Calibration
* **Status**: Accepted
* **Date**: 2026-09-07
* **Problem**:
  1. `ensure_operation_state` previously created `operation_state` with `current_revision = 1` and `match_status = PENDING_COUNTERPART` without writing a row to `reconciliation_revision`. As a result, stored revision logs began at Revision 2.
  2. Reported timeline evidence showed a 120-second default SLA waiting window (`pending_sla_seconds = 120`) and worker polling sweep execution 16s past deadline, which differed from earlier 5s SLA descriptions.
* **Selected Approach**:
  - Updated `ensure_operation_state` in [repository.py](src/db/repository.py) to atomically insert Revision 1 (`PENDING_COUNTERPART`) into `reconciliation_revision` using `ON CONFLICT (operation_key, revision_number) DO NOTHING` to guarantee retry idempotency.
  - Updated `apply_reconciliation_decision` in [repository.py](src/db/repository.py) to enrich Revision 1 with event IDs or increment revision on status transition (`PENDING_COUNTERPART` → `BREAK` [Rev 2] → `MATCHED` [Rev 3]).
  - Updated Streamlit UI in [app.py](src/ui/app.py) to explicitly distinguish stored revisions (`Stored Database Record`) from reconstructed historical information (`Reconstructed Initial State [Legacy Pre-Fix]`), preserving existing data without fabricating records.
  - Calibrated documentation and UI wording across [context.md](context.md), [flow.md](flow.md), and [app.py](src/ui/app.py) to accurately state the 120-second default SLA timeout window (`pending_sla_seconds = 120`) and periodic worker polling sweeps.
  - Verified with fresh transaction `TXN-LIVE-KAFKA-003` through Kafka, confirming that Revision 1 (`PENDING_COUNTERPART`), Revision 2 (`BREAK`), and Revision 3 (`MATCHED`) are all genuinely stored in `reconciliation_revision`.
* **Affected Files**:
  - [repository.py](src/db/repository.py)
  - [app.py](src/ui/app.py)
  - [demo_live_streaming.py](scripts/demo_live_streaming.py)
* **Verification**: Verified via `python scripts/demo_live_streaming.py` with 100% empirical database proof for `TXN-LIVE-KAFKA-003`.

---

### DEC-019: Exception Queue Filtering, Batch Report CSV Export & Airflow Container Pipeline Verification
* **Status**: Accepted
* **Date**: 2026-09-08
* **Problem**:
  1. Exception queue UI required verification that overdue breaks appear as `OPEN` exceptions, late counterparts transition them to `RESOLVED`, and resolved cases remain accessible via status filtering with opening/resolution timestamps.
  2. Batch reports required verification that daily close runs display run IDs, scope, cutoff time, and quality gate results, with 1-to-1 operation counting (preventing revision double-counting), CSV file downloads, and non-mutating historical rule backfill dry-runs.
  3. Airflow DAG execution needed verification through the live `ledgersync-airflow` container to ensure all tasks execute in sequence against the PostgreSQL database.
* **Selected Approach**:
  - Updated Overview metric in [app.py](src/ui/app.py) to query `SELECT COUNT(*) FROM exception_case WHERE status IN ('OPEN', 'ACKNOWLEDGED', 'ESCALATED')`.
  - Updated Exception Queue UI in [app.py](src/ui/app.py) with `break_type` and `status` dropdown filters (`ALL`, `OPEN`, `ACKNOWLEDGED`, `RESOLVED`), displaying case ID strings, formatted amounts, opening times (`opened_at`), and resolution times (`resolved_at`). Verified resolution of case `0e16242d-f038-4e13-a65d-4e416aa41e61` (`TXN-LIVE-KAFKA-003`).
  - Updated Batch Reports UI in [app.py](src/ui/app.py) to display `reconciliation_run` list, detailed `report_result` snapshots, "📥 Download Report CSV" button (`st.download_button`), and Historical Rule Version Backfill dry-run integration (`src.batch.backfill`).
  - Updated [daily_reconciliation_dag.py](airflow/dags/daily_reconciliation_dag.py) with environment variables (`DATABASE_URL`, `PYTHONPATH`), XCom run ID passing (`do_xcom_push=True`), and single-run `--once` flag on `export_worker`.
  - Triggered and verified full Airflow DAG run `manual__2026-09-07T18:35:29+00:00` in container `ledgersync-airflow` with 100% task completion across `run_daily_close_snapshot`, `run_data_quality_gates`, and `export_parquet_manifests`.
* **Affected Files**:
  - [app.py](src/ui/app.py)
  - [export_worker.py](src/worker/export_worker.py)
  - [report_runner.py](src/batch/report_runner.py)
  - [daily_reconciliation_dag.py](airflow/dags/daily_reconciliation_dag.py)
* **Verification**: Verified via Airflow container task execution, database verification, and Streamlit UI server check on `http://localhost:8501`.

---

### DEC-020: Tubik Fintech Visual System UI Redesign & Dark/Light Theme Architecture
* **Status**: Accepted
* **Date**: 2026-09-08
* **Problem**: The Streamlit interface required a modern visual redesign to match the premium quality of the Tubik Fintech Dashboard reference while maintaining LedgerSync's near-real-time reconciliation workflows, dynamic health checks, and full database auditability.
* **Selected Approach**:
  - Derived design system tokens from Tubik reference: Dark mode background (`#0B0E14`), card containers (`#141A26` / `#1A2232`), cyan/blue glow gradients, rounded corners (`16px`), pill badges, and compact metric typography.
  - Implemented persistent theme switcher in sidebar toggling between Dark Mode (`#0B0E14`) and Light Mode (`#F0F3F9`) via dynamic custom CSS injection.
  - Implemented dynamic service health checker (`check_system_health()`) testing PostgreSQL connection, worker state, and Kafka event delivery.
  - Redesigned all 4 core screens: Overview Dashboard (metric cards, match distribution chart, recent activity), Exception Queue (search, break/status filters, interactive case adjudication panel), Transaction Timeline (status banner, visual step-node revision timeline, side-by-side evidence), and Batch Reports & Replay (runs table, snapshot inspector, CSV download, dry-run backfill engine).
* **Affected Files**:
  - [app.py](src/ui/app.py)
* **Verification**: Visually verified across all 4 screens in Dark and Light modes using browser subagent with 7 captured screenshots on `http://localhost:8501`.

---

### DEC-021: Public Release Security Hardening & Repository Isolation
* **Status**: Accepted
* **Date**: 2026-12-06
* **Problem**: Preparing LedgerSync for public GitHub release exposed repository isolation gaps (no `.git`/`.gitignore`), Airflow `BashOperator` command injection in `backfill_dag.py`, unescaped HTML rendering (`unsafe_allow_html=True`) and unauthenticated writes in `src/ui/app.py`, hardcoded `postgres:postgres` fallbacks, unguarded destructive sync in `sync_to_main_db.py`, root container execution, and local path disclosures in docs.
* **Selected Approach**:
  - Initialized dedicated `.git` repository inside `ledgersync/` with `.gitignore` and `.dockerignore` excluding `pg_data/`, `pg_dist/`, `pg_bin*.zip`, `postgres.log`, `data/`, `.env`, and caches.
  - Replaced `BashOperator` shell interpolation in [backfill_dag.py](airflow/dags/backfill_dag.py) with `PythonOperator` + strict `validate_backfill_dates()` in [backfill.py](src/batch/backfill.py).
  - Added `escape_html()` for all dynamic HTML values and `is_write_authorized()` (`UI_ADMIN_TOKEN` / `ALLOW_LOCAL_UNAUTH_UI`) in [app.py](src/ui/app.py).
  - Added `--confirm` + `ALLOW_DESTRUCTIVE_SYNC=true` guards in [sync_to_main_db.py](scripts/sync_to_main_db.py), `scram-sha-256` auth in [start_local_postgres.py](scripts/start_local_postgres.py), non-root `appuser` in [Dockerfile](Dockerfile), `127.0.0.1` port bindings & env-parameterized credentials in [docker-compose.yml](docker-compose.yml), and pinned [requirements.txt](requirements.txt).
* **Affected Files**:
  - [.gitignore](.gitignore), [.dockerignore](.dockerignore), [.env.example](.env.example), [Dockerfile](Dockerfile), [docker-compose.yml](docker-compose.yml), [requirements.txt](requirements.txt)
  - [backfill_dag.py](airflow/dags/backfill_dag.py), [daily_reconciliation_dag.py](airflow/dags/daily_reconciliation_dag.py), [backfill.py](src/batch/backfill.py), [app.py](src/ui/app.py)
  - [sync_to_main_db.py](scripts/sync_to_main_db.py), [start_local_postgres.py](scripts/start_local_postgres.py), [demo_live_streaming.py](scripts/demo_live_streaming.py), [startup_all.py](scripts/startup_all.py)
  - [test_security_fixes.py](tests/test_security_fixes.py)
* **Verification**: Verified via `pytest` security & unit test suites, `git` isolation checks, and `docker compose config` validation.

---

## Meaningful Library Choices & Cost Rationale


1. **PostgreSQL 16**: Primary operational storage for transactions, locking (`FOR UPDATE SKIP LOCKED`), and outbox logging. Cost: $0 (open source).
2. **PySpark 3.5.1**: High-throughput distributed streaming ingestion from Kafka. Cost: $0.
3. **psycopg 3.3.5 / psycopg-binary**: Native PostgreSQL driver supporting `FOR UPDATE SKIP LOCKED`, dict row mapping, and transaction management. Cost: $0.
4. **Pydantic 2.8.0**: Strict boundary validation of raw JSON payloads. Cost: $0.
5. **PyArrow 25.0 / Pandas 3.0**: Parquet file generation and SHA-256 manifest calculation for local object store archives. Cost: $0.
6. **Streamlit 1.63**: Interactive operations dashboard and transaction timeline audit interface. Cost: $0.
