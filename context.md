# Current handoff — GitHub upload preparation (2026-09-23)

User requested upload to GitHub account `partht0902`. Proposed repository name: `LedgerSync`, private by default; no repository has been created or uploaded yet. Added `.gitignore` for environment secrets, caches, local database files, infrastructure data and generated exports. A narrow credential-pattern scan found no matching GitHub tokens, AWS access-key IDs or private-key headers in inspected text files; this is not a comprehensive secret audit.

Git directory inspection failed in the sandbox; the requested outside-sandbox inspection was declined. GitHub CLI is unavailable. The in-app browser is signed out of GitHub and has been left on its sign-in page for user completion. Authentication is the current upload blocker; do not claim a remote repository or successful push. No financial data or application logic was changed.

---
## Previous handoff — System design documentation (2026-09-23)

Created [Complete System Design Document — LedgerSync](docs/complete-system-design.md) from source inspection: all 23 requested architecture areas, 12 Mermaid diagrams, full 14-table PostgreSQL column dictionary, endpoint contracts, current/legacy deployment distinctions, interview explanation and explicit open questions. Source links and document structure were checked. No application code, database records, configuration or running services were modified; no new runtime test or service-health claim is made.

Important as-built gaps are documented separately from recommendations: global unresolved-conflict lookup, committed worker claims without reclaim, incomplete identity/version handling, mutable initial revision, report cutoff/offset metadata not enforcing historical scope, quality gates that only fail empty results, non-atomic filesystem export, incomplete reversal/backfill behavior and destructive main-database synchronization. These findings do not constitute implemented fixes or new architecture decisions. `decisionl.md` and `flow.md` therefore remain unchanged. Runtime cost remains ₹0.

---
## Previous handoff — Reference 07 (2026-09-12)

The retained actual Python application at http://localhost:8520/#overview now serves REFERENCE 07. DEC-027 corrects Eclipse 06's composition after user rejection: measured centered two-line typography, 500px desktop circle, 63px header, pinned scroll sequence, white mobile menu and compact gradient working-page headers. All four desktop/mobile screenshots were captured and visually reviewed in `verification/reference-07`. Theme control is now in the bottom utility row; mobile menu makes main/footer inert. Backend logic, schemas, records and API contracts are unchanged. ₹0 local runtime; no new packages or external runtime services.

Fresh verification: 1440×900 and 390×844 layouts, all four routes, mobile menu/Escape, search, light/dark, pause/resume, scroll progress, and dashboard bypass focusing the register at y80. `node --check web/app.js`, `node tests/test_web_accessibility.cjs`, and seven HTTP API unittest checks pass. Previous detailed workflow regression remains recorded below; it was not all rerun for this geometry correction. No successful live reconciliation or case write is claimed. Commercial reference fonts and exact frame timing remain differences.

Launch if stopped: `& "C:\Users\Parth\AppData\Local\Python\pythoncore-3.14-64\python.exe" "C:\Users\Parth\bank\LedgerSync-Redesigned\launch_ui.py"`. Direct work entry: http://localhost:8520/#overview?work=1. Current screenshots and verification: [Reference 07](verification/reference-07/README.md).

---
## Previous handoff — Eclipse 06 (2026-09-12)

Implemented in `C:\Users\Parth\bank\LedgerSync-Redesigned`. The actual Python application is running on **http://localhost:8520** with explicit read-only synthetic preview data. Direct working dashboard: **http://localhost:8520/#overview?work=1**. Look for ECLIPSE 06 in the footer. DEC-026 is the current visual decision.

Delivered: reference-led opening composition, original luminous circle/radial geometry, asymmetric heavy type, redesigned navigation with mobile menu, flat full-width register, chapter layouts for all four screens, dark/light themes, actual entrance/scroll/reveal animations, persistent pause and reduced-motion support. No backend/storage/schema changes. Runtime cost remains ₹0; no external assets, APIs, packages or cloud deployment.

Verified: actual Python app in browser at 1280×720 / 1440×900, 390×844 mobile and 768×1024 tablet. All four screens captured; mobile title/tablet split/laptop ring corrected after visual inspection. Search, channel/date/decision/case filters, sorting, pagination with 19 disposable in-memory records, evidence/revisions, report membership, CSV action, disabled preview acknowledgement/replay, theme persistence, motion, mobile menu and Escape checked. Failed live connection verified against an intentionally unreachable local endpoint with the installed psycopg driver. No silent fixture substitution. Temporary QA servers on 8521/8522 stopped; deliverable server on 8520 retained.

Checks: `node --check web/app.js`; `node tests/test_web_accessibility.cjs` (passed); installed Python `-m pytest tests/test_reducer.py tests/test_scenarios.py tests/test_web_api.py -q` (**18 passed**). Seven HTTP tests also passed under unittest. The bundled Python lacked pytest and psycopg, so final regression/live-failure checks used the installed project interpreter, with no installation.

Exact PowerShell launch command if the retained server is stopped:

```powershell
& "C:\Users\Parth\AppData\Local\Python\pythoncore-3.14-64\python.exe" "C:\Users\Parth\bank\LedgerSync-Redesigned\launch_ui.py"
```

Append `--live` with the existing DATABASE_URL for live records. This launcher does not start workers, reset data or migrate schema. `OPEN_REDESIGNED_UI.cmd` now has Python discovery fallbacks; the double-click path itself was not separately browser-tested.

Limits: no successful live PostgreSQL/Kafka/Airflow end-to-end run or financial case mutation. Reduced-motion preference tested in the unit harness, without changing the user's OS setting. Replay backend remains unfinished. Browser reference inspection covered opening composition, scroll progression and mobile overlays, not exact frame timing. Full test ledger and screenshots: [verification/README.md](verification/README.md).

---
## Previous handoff — Orbit 05 (2026-09-11)

Current deliverable: SCS-inspired dark frontend, original CSS orbit, large uppercase headline, scroll transforms, pause/reduced-motion support, restyled four operational screens and retained light appearance. Launch `python launch_ui.py`; open http://localhost:8520 and verify ORBIT / 05. Preview remains default, with synthetic fixtures; --live requires your existing DATABASE_URL.

Validation: `node --check web/app.js`; seven Python HTTP API tests passed; Node DOM-stub smoke checks passed for four screens, search, theme, motion and error states. No browser visual or live database verification was performed for Orbit 05. Studio 04 visual evidence below is historical. Local runtime cost ₹0; backend and stored data unchanged. DEC-025 records the implementation decision.

Next local action: extract updated ZIP, stop the previous UI terminal, launch the new folder, inspect the design on 8520. Preserve database volumes and runtime folders.

---
## Previous handoff

# Current handoff — Studio 04 (2026-09-09)

Primary UI: dedicated frontend `web/`, served by `serve_workspace.py` via `python launch_ui.py`. Open http://localhost:8520. Preview is default; `--live` requires explicit DATABASE_URL. See INSTALL_UI.md. DEC-024 supersedes older visual/launcher decisions below.

Completed: four screen redesign, original local sculpture asset, light/dark theme, operational filters, source/revision evidence, case inspection, report CSV, Python same-origin API, loopback and write safeguards. Backend workers and database are preserved. Local runtime cost remains ₹0 with no cloud API.

Validation: `node --check web/app.js`; `python -m unittest discover -s tests -p test_web_api.py -q` (7 passed). Browser inspected actual frontend with synthetic responses including exception filter and report membership. Python HTTP API tested separately; user's live PostgreSQL pipeline was not re-run here. Prior backend completion claims below are historical reports, not fresh verification.

Next local action: extract package, launch on 8520, inspect preview, then use --live with your existing database. Do not delete existing data/volumes. Do not use older ports 8501/8517 to assess this release.

---
## Historical handoff records

## Current release: Workspace 03 (DEC-023)

User requested a more distinctive UI after successfully opening the first redesign. The current source now includes the emerald reconciliation summary, lime review card, observed hourly activity, channel composition, sortable/paged transactions and a ledger/gateway comparison strip. Latest verification: `python -m pytest -q tests/test_ui_redesign.py` → **18 passed in 2.42s**. HTML layout proofs regenerated; no native browser/live DB verification in this iteration. Launch path and port remain `python launch_ui.py` → localhost:8517. Read INSTALL_UI.md first. No new runtime dependencies or backend changes.

## Launch correction — DEC-022

Use `python launch_ui.py` or `OPEN_REDESIGNED_UI.cmd` in the extracted package. The launcher resolves its own folder → validates the redesigned app → sets explicit preview mode → checks loopback port 8517 → runs Streamlit using the absolute app path. Use http://localhost:8517. An existing localhost:8501 instance is independent. `--live` requires DATABASE_URL. No processes are killed and no database is reset.

# Current UI redesign handoff — 2026-09-08

**Current authority for the UI: DEC-021 and INSTALL_UI.md.** The previous report below is preserved as historical material; its “fully verified” statements do not certify this redesign or the unfinished backend replay implementation.

- Delivered: replacement four-screen Streamlit workspace, original light/dark financial visual system, explicit preview mode, transaction drill-down, report CSV and audited acknowledgement code. Original entry point retained at `src/ui/app_before_redesign.py`.
- Verified here: `python -m pytest -q tests/test_ui_redesign.py` → **15 passed in 2.16s**. `python scripts/render_ui_preview.py` → **8 static layout proofs generated**, with no AppTest exceptions. Browser reviewed the rendered static proofs; native controls are approximations in those HTML files.
- Environment used here: Python 3.12, Streamlit 1.63.0, psycopg 3.3.5; synthetic fixture mode only. No access to the user's running PostgreSQL, Kafka or Airflow services, so no live integration claims are made.
- ₹0: retained local Streamlit/Python deployment, local CSS/SVG/assets, no paid services or cloud publication.
- Known gap found in supplied source: candidate-rule evaluation in `src/batch/backfill.py` is a placeholder. The UI disables replay and explains why. Heartbeats are unavailable; source activity is not represented as proof that workers are running.
- Next local action: follow `INSTALL_UI.md`, preview first, then launch with your existing DATABASE_URL and OFFLINE_DEMO=false. Inspect an existing transaction and report; verify acknowledgement using a disposable case if needed. No schema reset or migration is necessary.
- Scope limits: latest 10000 operations/cases and 500 runs, 30 overview rows and 100 case rows; currency uses the source two-decimal minor-unit contract.

---

## Historical handoff follows

# Project Context & Handoff (`context.md`) - LedgerSync v2.0

> **Current Status**: FULLY INTEGRATED & VERIFIED across Kafka Broker, Spark Streaming, PostgreSQL, Background Workers, Airflow Container DAG, Parquet Outbox Exports, and Streamlit Operations UI.  
> **Verification Date**: 2026-09-07  
> **Cost Constraint**: Strict ₹0 (100% local execution, zero cloud/paid APIs)  
> **Authoritative Links**: [decisionl.md](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/decisionl.md) | [flow.md](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/flow.md) | [README.md](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/README.md) | [architecture_decision_record.md](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/docs/architecture_decision_record.md)

---

## 1. Project Purpose & Scope Constraints

LedgerSync v2.0 is an enterprise near-real-time payment reconciliation platform that reconciles bank internal ledger posting events against payment gateway callbacks. 

### Strict ₹0 Constraint & Operational Environment
* **Cost Rule**: 100% local, synthetic data, local disk/object storage archive. Zero paid APIs, cloud services, or paid infrastructure.
* **OS**: Windows 11 (PowerShell).
* **Runtime**: Python 3.14.5 core environment (`C:\Users\Parth\AppData\Local\Python\pythoncore-3.14-64\python.exe`) with PySpark, `kafka-python` (2.2.3), `psycopg` (3.2.12), and `streamlit` (1.63.0).
* **Primary Database**: PostgreSQL 17 container (`ledgersync-postgres`) running on `postgresql://postgres:postgres@localhost:5433/ledgersync` (host port `5433` avoiding 5432 host collisions).
* **Isolated Test Database**: `ledgersync_test` on `postgresql://postgres:postgres@localhost:5433/ledgersync_test` for non-destructive test resets (`ALLOW_TEST_DB_RESET=true`).
* **Kafka Broker**: Docker container `ledgersync-kafka` running on `127.0.0.1:9092`.
* **Airflow Container Engine**: Docker container `ledgersync-airflow` running on `http://localhost:8080`.
* **Streamlit Operations UI**: Running on `http://localhost:8501`.

---

## 2. Component Verification & Operational Status

| Architectural Layer | Implementation Symbol | Target Database / Runtime | Status | Observed Outcome |
| :--- | :--- | :--- | :--- | :--- |
| **PostgreSQL Database Engine** | [connection.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/db/connection.py), [repository.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/db/repository.py) | PostgreSQL 17 Container (`localhost:5433`) | **VERIFIED & PASSED** | Schema init, table truncation guards, UUID parameter casting, pessimistic row locking (`FOR UPDATE SKIP LOCKED`), and explicit error surfacing verified. |
| **Kafka Broker & Event Production** | [docker-compose.yml](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/docker-compose.yml), [ledger_generator.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/simulators/ledger_generator.py) | Docker Kafka (`127.0.0.1:9092`) | **VERIFIED & PASSED** | Produced events on `ledger.postings` & `gateway.callbacks`. Broker acks captured (`topic=ledger.postings, partition=0, offset=0/1`). |
| **Spark Streaming Ingestion** | [spark_ingest.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/ingestion/spark_ingest.py) | Microbatch Ingestion Engine | **VERIFIED & PASSED** | Microbatch 1 (3 records) & Microbatch 2 (1 record) processed from Kafka into PostgreSQL `raw_delivery`. Checkpoints updated in `./data/checkpoints/spark_ingest/`. |
| **Pure State Reduction Engine** | [reducer.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/engine/reducer.py) | Pure Python 3.14 | **VERIFIED & PASSED** | 9/9 reducer tests passed. Version precedence, status matching, and identity conflict resolution verified. |
| **Multi-Process Background Workers** | [reconciliation_worker.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/worker/reconciliation_worker.py), [deadline_worker.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/worker/deadline_worker.py) | Python Subprocesses (`subprocess.Popen`) | **VERIFIED & PASSED** | Independent process polling, 120s default SLA window (`pending_sla_seconds = 120`), periodic worker sweep past deadline to `BREAK` (`MISSING_GATEWAY`) with `OPEN` case, and late counterpart resolution to `MATCHED` (`RESOLVED`). Persists Rev 1 (`PENDING_COUNTERPART`), Rev 2 (`BREAK`), and Rev 3 (`MATCHED`) stored revisions. |
| **Parquet Outbox Exports** | [export_worker.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/worker/export_worker.py) | PyArrow / Pandas | **VERIFIED & PASSED** | Parquet files generated in `./data/s3_storage_test` with SHA-256 manifest records and outbox retry idempotency. |
| **Airflow Container Orchestration** | [daily_reconciliation_dag.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/airflow/dags/daily_reconciliation_dag.py) | Apache Airflow Container (`localhost:8080`) | **VERIFIED & PASSED** | Triggered `daily_reconciliation_dag` via `docker exec ledgersync-airflow airflow dags trigger daily_reconciliation_dag`. Recorded DAG Run ID: `manual__2026-09-07T18:35:29+00:00` (All 3 tasks `SUCCESS`). |
| **Streamlit Operations UI** | [app.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/ui/app.py) | Streamlit (`http://localhost:8501`) | **VERIFIED & PASSED** | Tubik Fintech visual redesign complete in Dark (`#0B0E14`) & Light (`#F0F3F9`) modes with persistent theme toggle, dynamic service health check, Tubik metric cards, searchable Exception Queue with case adjudication, visual revision timeline (`TXN-LIVE-KAFKA-003`), Batch Reports CSV download, and dry-run rule backfill engine. |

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
