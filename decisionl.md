# Technical Decision Log (`decisionl.md`) - LedgerSync v2.0

## DEC-027: Reference 07 — measured SCS composition

**Accepted, 2026-09-12.** Supersedes DEC-026's visual composition; retains its API, accessibility and local architecture. Follows [architecture decision record](docs/architecture_decision_record.md).

**Problem:** The user rejected Eclipse 06 as insufficiently close. Fresh browser measurements showed that its offset three-line heading, oversized ring and second toolbar contradicted the reference's centered two-line opening.

**Decision and evidence:** Match the observed 1440×900 opening geometry: 63px navigation, 500px circle centered at (720,450), headline rows at y342.5 and y460. Local headline bounds measure 1168.36×97.5 and 978.97×97.5 versus reference 1168.31×97.5 and 978.96×97.5. Use original CSS circle/linework, two centered LedgerSync phrases, slash navigation and orange circular CTA. Pin the opening during scroll-driven enlargement. Put theme/pause/refresh at the bottom edge. Mobile uses the observed centered mark, separate circular menu/CTA and white navigation overlay. Working pages adapt the reference's services-page gradient and centered title into compact headers so financial controls remain accessible.

**Tradeoffs:** System Arial Black is scaled to the observed headline bounds; glyphs and exact animation timing are not identical to commercial Bw Gradual. No reference logo, copy or assets are used. Reusing native JS/CSS avoids dependencies and preserves ₹0 local runtime. Pause retains stage height to avoid a layout jump; system reduced motion removes the extended stage. An open mobile menu makes background content inert.

**Verification:** Actual Python app on 8520 inspected at 1440×900 and 390×844; all four screens captured and reviewed. Dashboard bypass focuses register at y80, scroll pins hero at y0 with changing progress, mobile menu/Escape/search and themes verified. JS syntax, accessibility units and seven HTTP API tests pass. Detailed evidence and limits: [Reference 07 verification](verification/reference-07/README.md). No backend records, contracts or schemas changed.

## DEC-026: Eclipse 06 — reference-led composition and verified local workspace

**Visual composition superseded by DEC-027, 2026-09-12.** Superseded DEC-025's visual implementation. Retains DEC-024's frontend/Python API architecture and the financial architecture in [docs/architecture_decision_record.md](docs/architecture_decision_record.md).

**Problem/evidence:** Orbit 05 had not been browser verified. Its compact centered hero, blue palette and retained dashboard silhouette did not closely express the supplied SCS reference. Direct desktop/mobile browser inspection of o-scs.com showed an asymmetric oversized heading over luminous circular geometry, near-black ground, thin radial lines, slash-separated links and circular orange actions.

**Decision:** Retain plain JavaScript and the real local Python server. Recompose the opening at viewport scale around original gradient/mask geometry and offset heavy typography, with both a visible Open dashboard control and direct `#overview?work=1` entry. Rebuild the shared header, mobile disclosure menu, chapter headings and overview workspace composition. Move the old overview side rail below a full-width register; style evidence, exceptions and report membership as flat ruled work surfaces. The new `web/eclipse.css` defines this visual layer over the existing control/layout foundation. No new framework or library is necessary.

**Interaction:** Original CSS entrance and breathing animations, scroll-driven ring enlargement/text translation, and IntersectionObserver section reveals. Entrance animation runs only during route entry, avoiding repeated blur while filtering or changing theme. Global pause and system reduced-motion handling cover all screens. Mobile menu supports Escape; controls retain focus after theme/motion rerenders; financial table regions are keyboard focusable. A persistent preview label remains in the sticky brand area.

**Why:** The opening closely adapts the reference's visual hierarchy without copying its logo, company text, font files or proprietary assets. Dense financial rows and direct navigation avoid transferring marketing-page friction to operational tasks. Light theme uses a coherent warm neutral palette. Browser review led to a smaller laptop ring, a corrected mobile title size and stacked tablet work areas.

**Data/cost boundaries:** Backend reducers, schemas, records, SQL transactions and API contracts unchanged. Added only the static `/eclipse.css` allowlist entry. Break-reason filter derives from existing cases. Preview remains clearly synthetic, acknowledgement remains guarded and live failure never substitutes fixtures. Replay remains unavailable. No paid asset, package installation, external runtime call, deployment or subscription; strict local ₹0.

**Launcher:** Python is not on this shell's PATH. The Windows convenience launcher now checks `python`, then `py`, then the known installed per-user Python path. The verified launch uses the absolute installed Python executable. Port stays 8520.

**Verification:** Actual Python frontend/API browser checks at desktop, tablet and mobile sizes, all four screen screenshots, search/filter/sort, 19-record disposable pagination, revisions, source evidence, CSV click, preview acknowledgement rejection, theme/motion persistence and connection failure. Existing reducer/scenario/API suite: **18 passed**. Added accessibility unit harness passes. Full evidence and explicit live-test limits: [verification/README.md](verification/README.md). Successful real-database case acknowledgement and the full live ingestion pipeline were not exercised.

---

> **Authoritative Decision Reference**  
> This document details the technical and architectural decisions governing LedgerSync v2.0.  
> It incorporates and expands upon the existing [docs/architecture_decision_record.md](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/docs/architecture_decision_record.md).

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
  - [spark_ingest.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/ingestion/spark_ingest.py): `write_batch_to_postgres()`
  - [repository.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/db/repository.py): `insert_raw_delivery()`, `claim_pending_work()`
* **Verification**: Verified via `python -m pytest tests/test_postgres_concurrency_recovery.py` and `scripts/demo_e2e.py` on PostgreSQL 16 on `localhost:5432`.

---

### DEC-002: Composite Business Key Grain `(bank_id, channel, txn_ref, operation_id)`
* **Status**: Accepted
* **Date**: 2026-09-06
* **Problem**: Reconciling transactions across banking systems requires a stable business identity. Including event date in the key causes matching failures when a payment crosses midnight UTC.
* **Selected Approach**: Composite key `(bank_id, channel, txn_ref, operation_id)` where `operation_id = PAYMENT` for original payment, `operation_id = REV-01` for reversal.
* **Affected Files & Functions**:
  - [events.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/contracts/events.py): `SourceEventPayload`
  - [repository.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/db/repository.py): `build_operation_key()`
  - [reducer.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/engine/reducer.py): `evaluate()`

---

### DEC-003: Integer Minor Currency Units for Financial Calculations
* **Status**: Accepted
* **Date**: 2026-09-06
* **Selected Approach**: 64-bit Integer Minor Units (`amount_minor`) (e.g. INR 1,250.00 = `125000` paise). Float arithmetic is forbidden.
* **Affected Files & Functions**:
  - [events.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/contracts/events.py): `SourceEventPayload.amount_minor`
  - [reducer.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/engine/reducer.py): `evaluate()` amount check

---

### DEC-004: Three-Tier Identity Distinction & Deduplication Hierarchy
* **Status**: Accepted
* **Date**: 2026-09-06
* **Selected Approach**:
  1. *Delivery Identity* `(topic, partition, offset)` -> `raw_delivery` table idempotency via `ON CONFLICT DO NOTHING`.
  2. *Event Identity* `(source_system, event_id)` -> `canonical_event` deduplication.
  3. *Business Version* `(source_system, reconciliation_key, source_version)` -> `event_alias` or `event_conflict`.
* **Affected Files**: [repository.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/db/repository.py): `record_canonical_event_or_conflict()`

---

### DEC-005: Pure Reducer Function & Highest Source Version Precedence
* **Status**: Accepted
* **Date**: 2026-09-06
* **Selected Approach**: Implement `evaluate()` as a pure function: `evaluate(accepted_events, validation_conflicts, rule_config, evaluation_time) -> Decision`. Version precedence: highest `source_version` for a source system is active state.
* **Affected Files**: [reducer.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/engine/reducer.py)

---

### DEC-006: Explicit Clock SLA Deadlines & Background Deadline Worker
* **Status**: Accepted
* **Date**: 2026-09-06
* **Selected Approach**: Store `pending_since` and `due_at` in `operation_state`. Background `DeadlineWorker` queries overdue pending items past `due_at` using `FOR UPDATE SKIP LOCKED`.
* **Affected Files**:
  - [deadline_worker.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/worker/deadline_worker.py): `DeadlineWorker.run_once()`
  - [repository.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/db/repository.py): `get_overdue_pending_operations()`

---

### DEC-007: Transactional Outbox Pattern for Parquet Object Exports
* **Status**: Accepted
* **Date**: 2026-09-06
* **Selected Approach**: Insert outbox records into `export_outbox` within DB transaction. Asynchronous `ExportWorker` processes outbox items, generates Parquet files in `./data/s3_storage`, computes SHA256 checksums, and updates `export_manifest`.
* **Affected Files**: [export_worker.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/worker/export_worker.py): `ExportWorker.process_pending_outbox()`

---

### DEC-008: Dual Engine Storage Adapter (PostgreSQL Primary & SQLite Lightweight Fallback)
* **Status**: Accepted (Rationale Corrected)
* **Date**: 2026-09-06
* **Rationale Clarification**: PostgreSQL 16 is the primary authoritative database for LedgerSync. SQLite is maintained strictly as an optional lightweight local adapter for unit/smoke tests. PostgreSQL 16 runs 100% locally on `localhost:5432` with zero cost (satisfying ₹0 constraint without sacrificing RDBMS features).
* **Affected Files**: [connection.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/db/connection.py), [repository.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/db/repository.py)

---

### DEC-009: Portable Local PostgreSQL Server Execution (Zero-Cost Host Integration)
* **Status**: Accepted
* **Date**: 2026-09-06
* **Problem**: Running PostgreSQL in Docker on Windows hosts without Docker Desktop service elevation prevented database startup.
* **Selected Approach**: Created `scripts/start_local_postgres.py` using portable 64-bit PostgreSQL 16 binaries in `./pg_dist/pgsql/bin/`. Allows starting PostgreSQL 16 daemon on port 5432 locally without administrator privileges or paid cloud infrastructure.
* **Affected Files**: [start_local_postgres.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/scripts/start_local_postgres.py), [download_pg.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/scripts/download_pg.py)
* **Verification**: Verified via `psycopg.connect('postgresql://postgres@localhost:5432/ledgersync')` and 20 passing pytest integration tests.

---

### DEC-010: Parquet Export Item-Filtering Bug Fix & Checksum Manifest
* **Status**: Accepted
* **Date**: 2026-09-06
* **Problem**: `ExportWorker` previously selected all `reconciliation_revision` rows rather than filtering by claimed outbox item IDs. Also, `psycopg3` UUID type objects caused Pydantic and PostgreSQL query parameter type mismatches.
* **Selected Approach**: Fixed `ExportWorker.process_pending_outbox()` to parse `(operation_key, revision_number)` from outbox items and filter exact rows. Added explicit stringification and `%s::uuid` casts for PostgreSQL queries.
* **Affected Files**: [export_worker.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/worker/export_worker.py), [repository.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/db/repository.py)
* **Verification**: Verified via `test_postgres_concurrency_recovery.py::test_export_crash_and_retry_idempotency`.

---

### DEC-011: Fail-Closed Disposable Test Database Reset Protection (`reset_test_database_safely`)
* **Status**: Accepted
* **Date**: 2026-09-06
* **Problem**: Automated test suites and integration scripts previously executed `TRUNCATE ... CASCADE` against whatever `DATABASE_URL` was configured, creating severe risk of truncating production or main application databases (`ledgersync`).
* **Selected Approach**: Created `reset_test_database_safely(conn)` helper in [repository.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/db/repository.py). Inspects `SELECT current_database()`; if database name does not end with `_test` (e.g. `ledgersync_test`) and `ALLOW_TEST_DB_RESET=true` is not set, it fails closed with a `RuntimeError`.
* **Affected Files**: [repository.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/db/repository.py), [demo_e2e.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/scripts/demo_e2e.py), [demo_full_stack.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/scripts/demo_full_stack.py), [test_postgres_concurrency_recovery.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/tests/test_postgres_concurrency_recovery.py)
* **Verification**: Verified via pytest run where attempting to reset `ledgersync` database raised `RuntimeError: SAFETY CHECK FAILED`.

---

### DEC-012: Generator Exception Throw Handling Fix in Database Connection Pool (`connection.py`)
* **Status**: Accepted
* **Date**: 2026-09-06
* **Problem**: `get_db_connection()` wrapped `yield conn` inside a generic `except Exception:` block intended for PostgreSQL fallback connection errors. When an exception occurred within a transaction `with transaction() as conn:`, the generator caught the thrown exception and fell through to SQLite initialization, raising `RuntimeError: generator didn't stop after throw()`.
* **Selected Approach**: Separated `psycopg.connect()` connection establishment from the `yield conn` block in [connection.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/db/connection.py), allowing generator exceptions inside transactions to bubble up cleanly without falling through to SQLite.
* **Affected Files**: [connection.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/db/connection.py)
* **Verification**: Verified via `python -m pytest tests/` with 20/20 tests passing without generator errors.

---

### DEC-013: Multi-Process Full-Stack Verification Runner (`demo_full_stack.py`)
* **Status**: Accepted
* **Date**: 2026-09-06
* **Problem**: Previous verification relied on single-process in-line function calls rather than independent background worker processes, isolated test databases, and real elapsed wall-clock SLA deadline expiration.
* **Selected Approach**: Created [demo_full_stack.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/scripts/demo_full_stack.py). Spawns independent `ReconciliationWorker`, `DeadlineWorker`, and `ExportWorker` subprocesses via `subprocess.Popen` against `ledgersync_test` DB and isolated export folder `./data/s3_storage_test`. Verifies real wall-clock SLA expiration, late counterpart arrival resolution, outbox exports, and quality gates.
* **Affected Files**: [demo_full_stack.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/scripts/demo_full_stack.py)
* **Verification**: Executed `python scripts/demo_full_stack.py` with 100% verified status across all database and multi-process steps.

---

### DEC-014: Explicit PostgreSQL Connection Failure Handling & Mandatory SQLite Scheme
* **Status**: Accepted
* **Date**: 2026-09-07
* **Problem**: `get_db_connection()` previously caught PostgreSQL connection failures and silently fell back to SQLite, hiding PostgreSQL configuration or connection errors.
* **Selected Approach**: Updated `get_db_connection()` in [connection.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/db/connection.py). If `DATABASE_URL` starts with `postgresql://`, connection exceptions surface explicitly to the caller. SQLite is used only if `DATABASE_URL` explicitly starts with `sqlite://`.
* **Affected Files**: [connection.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/db/connection.py)
* **Verification**: Verified via `python -m pytest tests/`.

---

### DEC-015: Reproducible System Startup & Volume-Preserving Safe Shutdown Automation
* **Status**: Accepted
* **Date**: 2026-09-07
* **Problem**: System startup relied on machine-specific execution state, while shutdown lacked volume preservation guarantees.
* **Selected Approach**: Created [startup_all.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/scripts/startup_all.py) and [shutdown_all.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/scripts/shutdown_all.py). `startup_all.py` verifies native PostgreSQL 16 server readiness, applies DDL schema, and checks Docker engine status. `shutdown_all.py` stops project-owned processes (`pg_ctl stop`, `docker compose down`) while preserving `./pg_data/`, `./data/checkpoints/`, and `./data/s3_storage/`.
* **Affected Files**: [startup_all.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/scripts/startup_all.py), [shutdown_all.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/scripts/shutdown_all.py), [stop_local_postgres.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/scripts/stop_local_postgres.py), [docker-compose.yml](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/docker-compose.yml)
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
  - [docker-compose.yml](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/docker-compose.yml)
  - [demo_live_streaming.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/scripts/demo_live_streaming.py)
  - [spark_ingest.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/ingestion/spark_ingest.py)
  - [sync_to_main_db.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/scripts/sync_to_main_db.py)
  - [app.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/ui/app.py)
* **Verification**: 100% successful end-to-end execution of `scripts/demo_live_streaming.py` and Streamlit HTTP 200 verification on `http://localhost:8501`.

---

### DEC-017: Deep-Dive Transaction Timeline Audit UI & UUID String Formatting
* **Status**: Accepted
* **Date**: 2026-09-07
* **Problem**: The Transaction Timeline page in Streamlit previously displayed only a single wide `operation_state` table row. PyArrow / Streamlit rendered Python `uuid.UUID` objects as binary/numeric JSON-like objects.
* **Selected Approach**:
  - Enhanced `fetch_db_data()` in [app.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/ui/app.py) to map `uuid.UUID` objects to readable hex string representations (`str(v)`), eliminating raw numeric object artifacts.
  - Redesigned Transaction Timeline page into 4 comprehensive audit sections:
    1. **Current Reconciliation Status**: Status badge, operation key, metrics, primary decision reason, and SLA timestamps.
    2. **Reconciliation Revision Log**: Chronological history of all decision revisions (`ORDER BY revision_number ASC`), preserving initial state creation (`Rev 1: PENDING_COUNTERPART`) alongside stored revisions (`Rev 2: BREAK / Missing Gateway counterpart past SLA window`, `Rev 3: MATCHED / Both systems reported SUCCEEDED...`).
    3. **Related Exception History**: Detailed view of exception cases, opened timestamps (SLA deadline expiry), resolution timestamps (late counterpart arrival), and workflow statuses.
    4. **Referenced Evidence**: Side-by-side Ledger system and Gateway switch canonical events, event versions, source statuses, canonical statuses, and raw Kafka delivery metadata (`topic`, `partition`, `offset`, `delivery_id`).
* **Affected Files**: [app.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/ui/app.py)
* **Verification**: Verified via Streamlit UI HTTP 200 server check on `http://localhost:8501` and Python module import verification.

---

### DEC-018: Atomic Initial Revision Persistence & SLA Deadline Timing Calibration
* **Status**: Accepted
* **Date**: 2026-09-07
* **Problem**:
  1. `ensure_operation_state` previously created `operation_state` with `current_revision = 1` and `match_status = PENDING_COUNTERPART` without writing a row to `reconciliation_revision`. As a result, stored revision logs began at Revision 2.
  2. Reported timeline evidence showed a 120-second default SLA waiting window (`pending_sla_seconds = 120`) and worker polling sweep execution 16s past deadline, which differed from earlier 5s SLA descriptions.
* **Selected Approach**:
  - Updated `ensure_operation_state` in [repository.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/db/repository.py) to atomically insert Revision 1 (`PENDING_COUNTERPART`) into `reconciliation_revision` using `ON CONFLICT (operation_key, revision_number) DO NOTHING` to guarantee retry idempotency.
  - Updated `apply_reconciliation_decision` in [repository.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/db/repository.py) to enrich Revision 1 with event IDs or increment revision on status transition (`PENDING_COUNTERPART` → `BREAK` [Rev 2] → `MATCHED` [Rev 3]).
  - Updated Streamlit UI in [app.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/ui/app.py) to explicitly distinguish stored revisions (`Stored Database Record`) from reconstructed historical information (`Reconstructed Initial State [Legacy Pre-Fix]`), preserving existing data without fabricating records.
  - Calibrated documentation and UI wording across [context.md](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/context.md), [flow.md](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/flow.md), and [app.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/ui/app.py) to accurately state the 120-second default SLA timeout window (`pending_sla_seconds = 120`) and periodic worker polling sweeps.
  - Verified with fresh transaction `TXN-LIVE-KAFKA-003` through Kafka, confirming that Revision 1 (`PENDING_COUNTERPART`), Revision 2 (`BREAK`), and Revision 3 (`MATCHED`) are all genuinely stored in `reconciliation_revision`.
* **Affected Files**:
  - [repository.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/db/repository.py)
  - [app.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/ui/app.py)
  - [demo_live_streaming.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/scripts/demo_live_streaming.py)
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
  - Updated Overview metric in [app.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/ui/app.py) to query `SELECT COUNT(*) FROM exception_case WHERE status IN ('OPEN', 'ACKNOWLEDGED', 'ESCALATED')`.
  - Updated Exception Queue UI in [app.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/ui/app.py) with `break_type` and `status` dropdown filters (`ALL`, `OPEN`, `ACKNOWLEDGED`, `RESOLVED`), displaying case ID strings, formatted amounts, opening times (`opened_at`), and resolution times (`resolved_at`). Verified resolution of case `0e16242d-f038-4e13-a65d-4e416aa41e61` (`TXN-LIVE-KAFKA-003`).
  - Updated Batch Reports UI in [app.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/ui/app.py) to display `reconciliation_run` list, detailed `report_result` snapshots, "📥 Download Report CSV" button (`st.download_button`), and Historical Rule Version Backfill dry-run integration (`src.batch.backfill`).
  - Updated [daily_reconciliation_dag.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/airflow/dags/daily_reconciliation_dag.py) with environment variables (`DATABASE_URL`, `PYTHONPATH`), XCom run ID passing (`do_xcom_push=True`), and single-run `--once` flag on `export_worker`.
  - Triggered and verified full Airflow DAG run `manual__2026-09-07T18:35:29+00:00` in container `ledgersync-airflow` with 100% task completion across `run_daily_close_snapshot`, `run_data_quality_gates`, and `export_parquet_manifests`.
* **Affected Files**:
  - [app.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/ui/app.py)
  - [export_worker.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/worker/export_worker.py)
  - [report_runner.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/batch/report_runner.py)
  - [daily_reconciliation_dag.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/airflow/dags/daily_reconciliation_dag.py)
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
  - [app.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/ui/app.py)
* **Verification**: Visually verified across all 4 screens in Dark and Light modes using browser subagent with 7 captured screenshots on `http://localhost:8501`.

---

## Meaningful Library Choices & Cost Rationale


1. **PostgreSQL 16**: Primary operational storage for transactions, locking (`FOR UPDATE SKIP LOCKED`), and outbox logging. Cost: $0 (open source).
2. **PySpark 3.5.1**: High-throughput distributed streaming ingestion from Kafka. Cost: $0.
3. **psycopg 3.3.5 / psycopg-binary**: Native PostgreSQL driver supporting `FOR UPDATE SKIP LOCKED`, dict row mapping, and transaction management. Cost: $0.
4. **Pydantic 2.8.0**: Strict boundary validation of raw JSON payloads. Cost: $0.
5. **PyArrow 25.0 / Pandas 3.0**: Parquet file generation and SHA-256 manifest calculation for local object store archives. Cost: $0.
6. **Streamlit 1.63**: Interactive operations dashboard and transaction timeline audit interface. Cost: $0.

### DEC-021: Rebuild the operational UI around a compact local workspace
* **Status**: Accepted. Supersedes DEC-020's visual implementation and health/replay claims; preserves that record as historical context.
* **Date**: 2026-09-08
* **Problem and evidence**: The submitted `src/ui/app.py` retained oversized headings, radio navigation and wide raw tables after its theme change. `check_system_health()` could call workers operational when the queued count was merely nonnegative. The submitted `src/batch/backfill.py` contains an evaluation placeholder, so its zero-variation output cannot validate replay.
* **Decision**: Keep Streamlit and PostgreSQL, but replace the full presentation composition. A green sidebar and lime featured card establish hierarchy; compact filters, escaped semantic tables, a status distribution and timestamp-based arrival bars make the overview useful. A chronological timeline and separate source cards make evidence readable. Every screen shares explicit light/dark tokens. The visual direction is an original interpretation of the requested fintech dashboard style, not a licensed template copy.
* **Why these libraries**: Existing Streamlit handles local widgets, reruns and CSV downloads; existing psycopg provides parameterized queries and transactional acknowledgement. CSS and inline SVG avoid remote font, image, chart-service and icon-library dependencies. No paid services or assets were added. `requirements-ui.txt` records the versions used for isolated UI checks.
* **Alternatives rejected**: A theme-only patch would preserve the layout problem. A React/API migration would add two runtimes, API maintenance and a larger integration surface to this local project. Fabricating dashboard trend values, live health badges or replay success would undermine the audit function.
* **Data boundary**: `src/ui/data.py` uses an explicit `OFFLINE_DEMO=true` synthetic fixture path; PostgreSQL errors never activate it. Live overview reads are a bounded, read-only repeatable-read snapshot. Case acknowledgement locks the case, verifies OPEN, updates workflow state and appends actor/note audit in one transaction. It never changes reconciliation decisions. This new write path was reviewed against the supplied schema but requires local PostgreSQL verification.
* **Trade-offs**: Native Streamlit controls have styling limits and CSS selectors may need upkeep after framework upgrades. Queries cap operations/cases/runs at 10000/10000/500. Tables show capped rows, with no server-side pagination yet. Historical process activity does not prove liveness; UI says UNKNOWN where heartbeats are absent. Replay is disabled until real candidate-rule evaluation exists.
* **Affected code**: `src/ui/app.py`, `workspace.py`, `components.py`, `data.py`, `assets/dashboard.css`, `assets/preview.json`; `tests/test_ui_redesign.py`; `scripts/render_ui_preview.py`.
* **Verification**: 15 UI tests passed on Python 3.12 with Streamlit 1.63.0. All four pages in both themes rendered with AppTest; search, filters, theme navigation, preview write blocking, live failure behavior and CSV escaping were exercised. Static HTML proofs generated from the same element tree were inspected in a browser. These approximate native controls; live Streamlit browser/DB integration was not executed here. Earlier backend verification reports were not re-certified by this change.

### DEC-022: Absolute-path launcher and separate UI port
* **Status**: Accepted.
* **Problem**: The user's localhost screenshot shows the original Financial Operations Portal, despite the delivered ZIP containing the replacement entry point. An existing server or another project copy can make a correct installation appear unchanged.
* **Decision**: `launch_ui.py` resolves its own directory, validates the redesigned entry point and launches it on loopback port 8517 through the current Python interpreter. A Windows CMD wrapper makes it directly launchable. Preview is the default; live mode requires an explicit flag and DATABASE_URL.
* **Alternatives**: Reusing port 8501 risks the same ambiguity. Killing unidentified Python processes would interrupt unrelated work. Neither is needed.
* **Consequences**: Existing apps remain running independently. If 8517 is occupied, the launcher stops with an explanation. No new dependencies, external services, schema changes or cost.
* **Verification**: Entry point verified inside the archive; launcher check uses an absolute path. Windows double-click/browser launch requires the user's machine.

### DEC-023: Workspace 03 composition and data-led visuals
* **Status**: Accepted; extends DEC-021 and retains DEC-022 launcher.
* **Problem**: The initial redesign was usable but visually repetitive. The user requested a more distinctive professional interface across all screens.
* **Decision**: Replace the overview's equal-card/donut composition with a dominant emerald reconciliation summary and lime review desk; show hourly arrivals alongside channel composition. Use graphite navigation, continuous metric strips, transaction identity cells and a ledger/gateway bridge above evidence history.
* **Why**: The hierarchy puts match coverage and unresolved work first. Charts remain count-based and meaningful with small datasets. The 12-hour window ends at the last received operation, and its exact boundaries appear below it. Older arrivals are not silently included in this chart's total.
* **Behavior**: Overview sorting and 15-row paging operate within the existing bounded snapshot. Timeline comparison uses the highest accepted source version per side and leaves missing sources explicit. All prior data reads, acknowledgement safeguards and source-currency rules remain.
* **Alternatives rejected**: Invented activity, arbitrary financial totals, decorative payment cards and remote animation libraries add visual noise or misleading content. A frontend framework rewrite is unnecessary for this iteration and would expand the integration surface.
* **Files**: `src/ui/editorial.py`, `workspace.py`, `assets/dashboard.css`, `tests/test_ui_redesign.py`, `scripts/render_ui_preview.py`, `launch_ui.py`. No backend schema or worker changes.
* **Cost**: Existing Python/Streamlit, CSS and inline functional SVG; no new dependency or paid service.
* **Validation**: 18 AppTest checks passed, including pagination/order, empty snapshot, twelve hourly buckets, both themes, errors and preview write protection. Eight HTML proofs generated from the actual element tree; native widget appearance is approximated. No live browser/PostgreSQL check performed for this iteration.


### DEC-024: Studio 04 dedicated frontend and local Python API
* **Status**: Accepted. Supersedes DEC-021/DEC-023 visual architecture and DEC-022 port 8517 launch path; historical source files remain available.
* **Problem and evidence**: Repeated Streamlit changes retained oversized navigation, generic widget structure and insufficient control over composition. The user supplied a KAIB reference with a white architectural grid, thin dividers, horizontal navigation and metallic sculpture. A complete surface redesign was authorized.
* **Approach**: `web/index.html`, `web/app.js` and `web/style.css` implement a dedicated four-screen workspace. `serve_workspace.py` serves the assets and same-origin API through Python's standard library on loopback port 8520. `launch_ui.py` delegates to its `main()`. Existing `src/ui/data.py` supplies SQL reads and transactional acknowledgement.
* **Why these libraries**: Plain JavaScript/CSS avoids a Node build step for the user. Python's standard library requires no frontend installation or paid service. Existing psycopg is needed only for live database access. A React toolchain could support larger future interaction complexity but is unnecessary for these four views. Additional Streamlit CSS patches would retain the layout limitations demonstrated by previous attempts.
* **Design consequences**: Horizontal numbered navigation, compact table controls, a flat metric strip, source comparison and dedicated inspection panels replace the prior sidebar/card composition. Dark appearance, focus indicators and reduced-motion behavior remain. Counts/charts derive from loaded records; no invented financial trends or service health claims.
* **Data and security boundaries**: Preview is explicit, synthetic and write-disabled. Live failures do not substitute fixtures. The server validates loopback Host, allows only known asset paths, sanitizes public errors, protects acknowledgements with a per-process token and same-origin checks, escapes formula-like CSV values and serializes large integers as strings for BigInt formatting. No backend schema, reducer, ingestion, batch or worker behavior is changed by this UI iteration.
* **Artwork provenance**: `web/assets/reconciliation-sculpture.png` is an original generated 1536×1024 illustration, not copied KAIB branding. Creative direction: interlocking polished silver and white ribbon bands, fine etched metal, institutional financial technology, white background, no text or logo. Generated once using the image-generation tool; bundled locally with no runtime image API or external fetch. The image is decorative and makes no data claims.
* **Validation**: Seven Python HTTP API tests pass; JavaScript syntax passes; actual frontend browser checks cover preview overview/search, evidence, exception filtering, report details and theme. Browser QA uses `web-preview.cjs` synthetic API; Python API is tested separately over HTTP. No user database, full live pipeline, Windows double-click or mobile browser verification is claimed.
* **Limits**: Existing bounded snapshots remain. Historical rule replay stays unavailable. Worker heartbeat remains unknown. Legacy records do not gain fabricated stored revisions. The stdlib server is a local operator utility rather than a public production deployment.


### DEC-025: Orbit 05 — SCS-inspired motion and operational styling
* **Status**: Visual direction superseded by DEC-026, 2026-09-12. Originally accepted 2026-09-11. Supersedes DEC-024's visual direction only; its local Python API architecture and protection boundaries remain.
* **Problem**: The user selected https://www.awwwards.com/sites/scs and explicitly approved translating its dark composition and motion into LedgerSync. The live reference showed oversized uppercase text, a luminous circular graphic, radial lines, orange controls and scroll-driven enlargement.
* **Decision**: Rebuild the overview around an original abstract CSS orbit and layered type, with a direct Inspect transactions control. Keep horizontal navigation and the existing operational routes, but redesign shared typography, surfaces, table controls, inspection panels, source comparison and report presentation for a dark-first interface. Light appearance remains available.
* **Why**: The opening creates the desired visual identity while a direct jump gives access to operational work. Data tables retain 14px text and readable semantic status colors. The orbit is decorative and never indicates system health or derives invented financial values.
* **Implementation**: Native CSS conic/radial gradients, masks and transforms provide geometric effects without image downloads, Webflow, GSAP or a paid template. A passive scroll listener schedules at most one requestAnimationFrame update and adjusts the hero's --travel value. Existing fetch/API/data handling remains unchanged. The former generated sculpture is unused in this design but retained for legacy source compatibility.
* **Motion and accessibility**: Animation has a visible Pause motion control, persisted locally. System prefers-reduced-motion disables animation and scroll transforms. Keyboard focus remains visible; navigation and controls use native semantic HTML. Responsive CSS stacks source/report/case layouts at narrow widths. The hero grows rather than clipping when content size increases.
* **Alternatives**: Copying the SCS brand/logo, security-company copy or commercial assets would misrepresent LedgerSync. A full Webflow/GSAP migration would expand dependencies without improving these simple geometric effects. Both rejected. No new library, package installation, external hosting or spending is required.
* **Validation**: JavaScript syntax passes. Seven Python HTTP API checks pass. DOM-stub smoke check covers four view renderers, filtering, preview write protection, theme, motion and connection errors. This release was not browser- or live-database-tested; prior Studio 04 screenshots must not be treated as current visuals.
* **Files**: web/app.js, web/style.css, web/index.html, launcher display text, INSTALL_UI.md, context.md, flow.md. No schema/worker/reducer/ingestion/batch changes.

