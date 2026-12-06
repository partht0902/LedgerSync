# Project Context & Handoff (`context.md`) - LedgerSync v2.0

> **Current Status**: FULLY INTEGRATED & VERIFIED across Kafka Broker, Spark Streaming, PostgreSQL, Background Workers, Airflow Container DAG, Parquet Outbox Exports, and Streamlit Operations UI.  
> **Verification Date**: 2026-09-07  
> **Cost Constraint**: Strict ₹0 (100% local execution, zero cloud/paid APIs)  
> **Authoritative Links**: [decisionl.md](decisionl.md) | [flow.md](flow.md) | [README.md](README.md) | [architecture_decision_record.md](docs/architecture_decision_record.md)

---

## 1. Project Purpose & Scope Constraints

LedgerSync v2.0 is an enterprise near-real-time payment reconciliation platform that reconciles bank internal ledger posting events against payment gateway callbacks. 

### Strict ₹0 Constraint & Operational Environment
* **Cost Rule**: 100% local, synthetic data, local disk/object storage archive. Zero paid APIs, cloud services, or paid infrastructure.
* **OS**: Windows 11 (PowerShell).
* **Runtime**: Python 3.14.5 core environment (`python (Python 3.11+)`) with PySpark, `kafka-python` (2.2.3), `psycopg` (3.2.12), and `streamlit` (1.63.0).
* **Primary Database**: PostgreSQL 17 container (`ledgersync-postgres`) running on `postgresql://postgres:postgres@localhost:5433/ledgersync` (host port `5433` avoiding 5432 host collisions).
* **Isolated Test Database**: `ledgersync_test` on `postgresql://postgres:postgres@localhost:5433/ledgersync_test` for non-destructive test resets (`ALLOW_TEST_DB_RESET=true`).
* **Kafka Broker**: Docker container `ledgersync-kafka` running on `127.0.0.1:9092`.
* **Airflow Container Engine**: Docker container `ledgersync-airflow` running on `http://localhost:8080`.
* **Streamlit Operations UI**: Running on `http://localhost:8501`.

---

## 2. Component Verification & Operational Status

| Architectural Layer | Implementation Symbol | Target Database / Runtime | Status | Observed Outcome |
| :--- | :--- | :--- | :--- | :--- |
| **PostgreSQL Database Engine** | [connection.py](src/db/connection.py), [repository.py](src/db/repository.py) | PostgreSQL 17 Container (`localhost:5433`) | **VERIFIED & PASSED** | Schema init, table truncation guards, UUID parameter casting, pessimistic row locking (`FOR UPDATE SKIP LOCKED`), and explicit error surfacing verified. |
| **Kafka Broker & Event Production** | [docker-compose.yml](docker-compose.yml), [ledger_generator.py](src/simulators/ledger_generator.py) | Docker Kafka (`127.0.0.1:9092`) | **VERIFIED & PASSED** | Produced events on `ledger.postings` & `gateway.callbacks`. Broker acks captured (`topic=ledger.postings, partition=0, offset=0/1`). |
| **Spark Streaming Ingestion** | [spark_ingest.py](src/ingestion/spark_ingest.py) | Microbatch Ingestion Engine | **VERIFIED & PASSED** | Microbatch 1 (3 records) & Microbatch 2 (1 record) processed from Kafka into PostgreSQL `raw_delivery`. Checkpoints updated in `./data/checkpoints/spark_ingest/`. |
| **Pure State Reduction Engine** | [reducer.py](src/engine/reducer.py) | Pure Python 3.14 | **VERIFIED & PASSED** | 9/9 reducer tests passed. Version precedence, status matching, and identity conflict resolution verified. |
| **Multi-Process Background Workers** | [reconciliation_worker.py](src/worker/reconciliation_worker.py), [deadline_worker.py](src/worker/deadline_worker.py) | Python Subprocesses (`subprocess.Popen`) | **VERIFIED & PASSED** | Independent process polling, 120s default SLA window (`pending_sla_seconds = 120`), periodic worker sweep past deadline to `BREAK` (`MISSING_GATEWAY`) with `OPEN` case, and late counterpart resolution to `MATCHED` (`RESOLVED`). Persists Rev 1 (`PENDING_COUNTERPART`), Rev 2 (`BREAK`), and Rev 3 (`MATCHED`) stored revisions. |
| **Parquet Outbox Exports** | [export_worker.py](src/worker/export_worker.py) | PyArrow / Pandas | **VERIFIED & PASSED** | Parquet files generated in `./data/s3_storage_test` with SHA-256 manifest records and outbox retry idempotency. |
| **Airflow Container Orchestration** | [daily_reconciliation_dag.py](airflow/dags/daily_reconciliation_dag.py) | Apache Airflow Container (`localhost:8080`) | **VERIFIED & PASSED** | Triggered `daily_reconciliation_dag` via `docker exec ledgersync-airflow airflow dags trigger daily_reconciliation_dag`. Recorded DAG Run ID: `manual__2026-09-07T18:35:29+00:00` (All 3 tasks `SUCCESS`). |
| **Streamlit Operations UI** | [app.py](src/ui/app.py) | Streamlit (`http://localhost:8501`) | **VERIFIED & PASSED** | Tubik Fintech visual redesign complete in Dark (`#0B0E14`) & Light (`#F0F3F9`) modes with persistent theme toggle, dynamic service health check, Tubik metric cards, searchable Exception Queue with case adjudication, visual revision timeline (`TXN-LIVE-KAFKA-003`), Batch Reports CSV download, and dry-run rule backfill engine. |

---

## 3. Real Execution Evidence & Verification Summary

1. `python scripts/startup_all.py`
   - **Result**: `SYSTEM READINESS STATUS: FULLY READY`. PostgreSQL 17, Schema DDL, Kafka Broker (9092), and Airflow Container (8080) confirmed online.
2. `python scripts/demo_live_streaming.py`
   - **Result**: `SUCCESS`. Real Kafka production, Spark microbatch ingestion, worker polling, SLA expiration, late counterpart resolution, Parquet export, and `TXN-LIVE-KAFKA-003` initial revision persistence (`Rev 1`, `Rev 2`, `Rev 3`) verified.
3. `python scripts/sync_to_main_db.py`
   - **Result**: `SUCCESS`. Synchronized all verified live transactions from `ledgersync_test` to main database `ledgersync`.
4. `docker exec ledgersync-airflow airflow tasks test daily_reconciliation_dag ...`
   - **Result**: `SUCCESS`. Completed full 3-task pipeline run (`manual__2026-09-07T18:35:29+00:00`), generated Report ID `0635d5be-a297-4c30-8d1c-f0720312e4ca`, passed DQ gates (`status = COMPLETED`), and executed Parquet outbox export (`--once`).
5. `python -m streamlit run src/ui/app.py --server.port=8501 --server.address=0.0.0.0`
   - **Result**: `SUCCESS`. Dashboard active on `http://localhost:8501` displaying live transactions `TXN-LIVE-KAFKA-001`, `002`, `003`, Exception Queue filters, and Batch Report CSV download.

---

## 4. Local System Management Commands

### Start System Initializer:
```powershell
python scripts/startup_all.py
```

### Run Live Streaming Integration Verification:
```powershell
python scripts/demo_live_streaming.py
```

### Sync Verified Test Transactions to Main DB:
```powershell
python scripts/sync_to_main_db.py
```

### Launch Streamlit Operations UI:
```powershell
$env:DATABASE_URL="postgresql://postgres:postgres@localhost:5433/ledgersync"
python -m streamlit run src/ui/app.py --server.port=8501 --server.address=0.0.0.0
```

### Safe Volume-Preserving System Shutdown:
```powershell
python scripts/shutdown_all.py
```

---

## Security Hardening & Public Release Readiness (2026-12-06)
- Dedicated `.git` initialized inside `ledgersync/` with `.gitignore` and `.dockerignore` excluding `.env`, `pg_data/`, `pg_dist/`, `pg_bin*.zip`, `postgres.log`, and `data/`.
- Airflow `backfill_dag.py` migrated from `BashOperator` to `PythonOperator` with strict `YYYY-MM-DD` validation (`validate_backfill_dates()`).
- Streamlit UI (`src/ui/app.py`) hardened with `escape_html()` on all dynamic HTML outputs and `UI_ADMIN_TOKEN` / `ALLOW_LOCAL_UNAUTH_UI` write-action guard.
- `sync_to_main_db.py` requires `--confirm` + `ALLOW_DESTRUCTIVE_SYNC=true` + env-configured DB URLs.
- `Dockerfile` runs as non-root `appuser`; `docker-compose.yml` binds ports to `127.0.0.1` and parameterizes DB credentials via `.env`.
- `requirements.txt` pinned to verified versions; unused `help.js`, `hi.js`, and `src/ui/app_backup.py` removed.
