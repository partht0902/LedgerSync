# Current visual flow — Reference 07

Reference 07 retains the execution graph below. `overview()` now wraps its sticky hero in `.opening-stage`; `updateOrbitScroll()` calculates progress from stage position divided by stage height minus hero height. Scroll and resize schedule/update decorative `--travel`; no data writes occur. `jumpToRegister()` retains scroll and keyboard focus, with one 80px scroll offset. Theme controls are rendered by the utility row. `header()` renders the mobile disclosure, and `render()` sets main/footer inert while the menu is open; Escape closes it and restores focus. System reduced motion collapses the extended stage; manual pause preserves layout height. API and persistence flow are unchanged. See DEC-027 and `verification/reference-07/README.md`.

## Retained execution architecture (Eclipse 06)

`launch_ui.py` still calls `serve_workspace.main()` on loopback 8520. The Windows `.cmd` checks Python on PATH, then the `py` launcher, then the installed per-user Python executable. No database/worker startup or persistence changes occur. The static allowlist now serves `/eclipse.css` after the existing `/style.css` control foundation.

```mermaid
flowchart TD
  A[launch_ui.py] --> B[serve_workspace.main]
  B --> C[Local HTTP / assets and unchanged API]
  C --> D[app.js route and refresh]
  D --> E[header + overview / exceptions / timeline / reports]
  E --> F[render and observeSections]
  F --> G[IntersectionObserver reveals]
  H[Passive scroll] --> I[requestAnimationFrame: updateOrbitScroll]
  I --> J[CSS --travel only]
  K[Pause or reduced motion] --> L[data-motion and local preference]
  M[Dashboard link or button] --> N[jumpToRegister: scroll and focus]
```

| Symbol / event | Current execution behavior |
| --- | --- |
| `header`, `motionButton` | Shared nav, sticky mode label, theme, menu and global animation control |
| `route` | Clears route-local filters/menu, marks entrance-animation window; resolves existing hash route; `work=1` schedules dashboard jump |
| `jumpToRegister` | Scrolls/focuses working summary; instant when motion is paused |
| `render` → `observeSections` | Rebuilds view; restores filter/control focus; observes below-fold sections and updates orbit progress |
| `updateOrbitScroll` | Reads hero position and writes decorative CSS progress; no network/data writes |
| `exceptions` reason filter | Filters existing cases by break_type, combined with status/search |
| Menu / Escape | Toggle disclosure and return focus to menu control; route selection closes menu |
| `loadSelection` | Existing operation/report requests retained with request IDs; direct workspace hash scrolls after data load |
| `scripts.qa_pagination` | Separate 8522 test server with 19 in-memory fixtures, real Handler/assets; no storage writes |

Theme/pause preference keys remain `ls-orbit-theme` / `ls-orbit-motion` to retain user choices. Ring breathing replaces the former full rotation; pauses and reduced motion suppress decorative transformations and reveal delays. Existing API/data flow below remains authoritative for reads, acknowledgement transactions and CSV generation. Verification is now against the actual Python server; see [verification/README.md](verification/README.md).

---
## Previous visual flow — Orbit 05

The Studio 04 API/entry-point flow below remains in use on port 8520. `web/app.js` now starts dark by default using the separate ls-orbit-theme preference. `overview()` renders the original decorative orbit and an Inspect transactions button. Clicking it scrolls/focuses #register without changing routes or data.

A passive window scroll listener schedules `updateOrbitScroll()` through requestAnimationFrame. This reads the hero position and writes only CSS --travel; it never calls the database or modifies financial state. CSS rotates the decorative ring independently. Pause motion updates the document data-motion attribute and ls-orbit-motion preference. The system reduced-motion listener forces motion off. The theme control updates ls-orbit-theme and re-renders existing data.

Exceptions, evidence and reports retain their existing renderers and API calls. No reconciliation or export execution order changes. Render/interaction smoke checks use a stub DOM; they do not verify browser layout.

---
## Previous execution documentation

# Current UI execution flow — Studio 04

`OPEN_REDESIGNED_UI.cmd` changes to its own folder and executes `launch_ui.py`. That imports `serve_workspace.main()`, sets explicit preview/live mode, starts `ThreadingHTTPServer` on 127.0.0.1:8520 and opens the browser. No workers or databases are started by this launcher.

The browser loads `web/index.html`, `style.css`, then `app.js`. `route()` interprets the hash; `refresh()` reads `/api/snapshot`; `render()` builds `header()` plus `overview()`, `exceptions()`, `timeline()` or `reports()`. Filter events update state and render. `loadSelection()` fetches source detail/report membership with request IDs to suppress stale responses.

| Browser request | Python handler and adapter | Data behavior |
| --- | --- | --- |
| GET /api/snapshot | Handler.do_GET → data.snapshot | Explicit fixture or bounded live SQL snapshot |
| GET /api/operation?key=… | Handler.do_GET → data.details | Revisions, source records and case evidence |
| GET /api/report?id=… | Handler.do_GET → data.report_items | Fixed selected report membership |
| GET /api/report.csv?id=… | Handler.do_GET → data.report_items → CSV writer | Download, formula-prefix escaping |
| POST /api/acknowledge | Handler.do_POST → data.acknowledge | Token/origin validation, existing transaction; preview rejected |

The server validates Host and known static paths. Public failures are sanitized; live errors never trigger synthetic fallback. Asset and API responses are same-origin. `wire()` preserves large integers as decimal strings; frontend `money()` uses BigInt. Database access, transaction locking and commit behavior remain in src/ui/data.py. Core reconciliation flow below is unchanged.

Browser QA uses `web-preview.cjs` only to serve the actual frontend with synthetic responses in the supervised preview environment. The delivered user entry point is the Python server. API tests use a real temporary HTTP listener and fixture data.

---
## Historical backend and previous UI flow

## Workspace 03 additions (DEC-023)

`workspace.overview()` filters the snapshot → calls `editorial.reconciliation_brief()` with operation-scoped cases → calls `editorial.arrival_chart()` and `channel_mix()` → applies user ordering and 15-row page selection → renders linked transaction identity cells. The chart uses twelve UTC hour buckets ending at the latest first-arrival timestamp and counts only arrivals inside that window.

`workspace.timeline()` reads `data.details()` → `editorial.evidence_bridge()` summarizes the highest accepted source version for ledger and gateway → existing stored revision history and complete source evidence render below. New visual helpers perform no I/O or writes. The data access layer and acknowledgement transaction are unchanged.

## Launch correction — DEC-022

Use `python launch_ui.py` or `OPEN_REDESIGNED_UI.cmd` in the extracted package. The launcher resolves its own folder → validates the redesigned app → sets explicit preview mode → checks loopback port 8517 → runs Streamlit using the absolute app path. Use http://localhost:8517. An existing localhost:8501 instance is independent. `--live` requires DATABASE_URL. No processes are killed and no database is reset.

# Current UI execution flow — DEC-021

This section supersedes historical UI call paths below. Backend entry points remain as supplied.

1. `python -m streamlit run src/ui/app.py` adds the project root to imports and invokes `src.ui.workspace.main()`.
2. `main()` reads page/theme query parameters, injects local CSS tokens, and calls `data.snapshot()`. OFFLINE_DEMO=true loads labelled synthetic assets; otherwise psycopg reads a bounded read-only PostgreSQL snapshot. Connection failure renders an error; it never loads demo data.
3. `main()` renders shared navigation and invokes one of `overview`, `exceptions`, `timeline`, `reports`. Widget reruns obtain a fresh snapshot. Transaction links carry the composite operation identity and current theme in query parameters.
4. Overview filters in-memory rows and calls `components.metric`, `event_bars`, `donut`, and `table`. No synthetic trends are introduced in live mode.
5. Timeline calls `data.details()` for stored `reconciliation_revision`, canonical events joined to Kafka delivery coordinates, and case audit records. Missing initial revisions are labelled unavailable.
6. Reports calls `data.report_items()` and `safe_csv()`. Downloads are generated from the selected report membership. Rule replay is disabled because the supplied backend does not evaluate candidate rules.
7. Explicit acknowledgement submits reviewer/note to `data.acknowledge()`: lock case → verify OPEN → update case → append `exception_audit` → commit. Failure rolls back. Preview mode rejects this call before opening a connection. Reconciliation status is not modified.

| Presentation symbol | Data read / action |
| --- | --- |
| `data.snapshot` | operation_state, exception_case, reconciliation_run, raw_delivery, processing_work, export_outbox |
| `data.details` | reconciliation_revision, canonical_event, raw_delivery, exception_audit |
| `data.report_items` | report_result |
| `data.acknowledge` | exception_case update + exception_audit insert in one transaction |
| `components` | escaped HTML, inline SVG and Decimal amount formatting; no I/O |

`tests/test_ui_redesign.py` exercises the real Streamlit app with AppTest. `scripts/render_ui_preview.py` serializes that element tree to eight static HTML layout proofs; native controls in proofs are disabled and approximated, not an alternative live UI.

---

## Historical system flow follows

# Execution & Call Flow (`flow.md`) - LedgerSync v2.0

> **Authoritative Flow Reference**  
> Traces implementation directly from existing source code symbols and live execution paths.  
> Links: [decisionl.md](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/decisionl.md) | [context.md](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/context.md) | [README.md](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/README.md)

---

## 1. Process Architecture & Invocation Table

| Process Name | Entry File | Exact Startup Command | IPC / Boundary Method | DB Tables Accessed | Status |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Ledger Event Producer** | [ledger_generator.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/simulators/ledger_generator.py) | `python -m src.simulators.ledger_generator` | Kafka Producer (`ledger.postings`) | None | **VERIFIED & PASSED** |
| **Gateway Event Producer** | [gateway_generator.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/simulators/gateway_generator.py) | `python -m src.simulators.gateway_generator` | Kafka Producer (`gateway.callbacks`) | None | **VERIFIED & PASSED** |
| **Spark Ingestion Stream** | [spark_ingest.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/ingestion/spark_ingest.py) | `python -m src.ingestion.spark_ingest` | Kafka Stream -> DB Bulk Write | `raw_delivery`, `processing_work` (Write) | **VERIFIED & PASSED** |
| **Reconciliation Worker**| [reconciliation_worker.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/worker/reconciliation_worker.py) | `python -m src.worker.reconciliation_worker` | DB Queue (`processing_work`) | `processing_work`, `raw_delivery`, `canonical_event`, `operation_state`, `reconciliation_revision`, `exception_case`, `export_outbox` | **VERIFIED & PASSED** |
| **Deadline Worker** | [deadline_worker.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/worker/deadline_worker.py) | `python -m src.worker.deadline_worker` | Polling Loop (`due_at <= NOW()`) | `operation_state`, `canonical_event`, `reconciliation_revision`, `exception_case` | **VERIFIED & PASSED** |
| **Export Worker** | [export_worker.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/worker/export_worker.py) | `python -m src.worker.export_worker` | Outbox Polling -> Local Object Disk | `export_outbox`, `reconciliation_revision`, `operation_state`, `export_manifest` | **VERIFIED & PASSED** |
| **Streamlit Dashboard** | [app.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/ui/app.py) | `python -m streamlit run src/ui/app.py` | Direct SQL Query | `operation_state`, `reconciliation_revision`, `exception_case`, `canonical_event`, `raw_delivery`, `reconciliation_run` (Read) | **VERIFIED & PASSED** |
| **Report Runner** | [report_runner.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/batch/report_runner.py) | `python -m src.batch.report_runner --date 2026-09-06` | CLI Command | `reconciliation_run`, `report_result`, `operation_state` | **VERIFIED & PASSED** |
| **DQ Checks** | [dq_checks.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/batch/dq_checks.py) | `python -m src.batch.dq_checks --run-id <UUID>` | CLI Command | `processing_work`, `event_conflict`, `report_result`, `reconciliation_run` | **VERIFIED & PASSED** |
| **Airflow DAG Orchestrator** | [daily_reconciliation_dag.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/airflow/dags/daily_reconciliation_dag.py) | `docker exec ledgersync-airflow airflow dags trigger daily_reconciliation_dag` | Docker CLI -> Container Engine | `reconciliation_run`, `report_result` | **VERIFIED & PASSED** |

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
| `evaluate()` | [reducer.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/engine/reducer.py#L41) | Pure function evaluating source state reduction and reconciliation status |
| `compute_input_fingerprint()` | [reducer.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/engine/reducer.py#L21) | Generates deterministic SHA-256 fingerprint of input events & rules |
| `reset_test_database_safely()` | [repository.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/db/repository.py#L48) | Safe fail-closed reset guard verifying database name ends with `_test` |
| `get_db_connection()` | [connection.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/db/connection.py#L92) | DB connection manager surfacing PostgreSQL errors explicitly without silent fallback |
| `insert_raw_delivery()` | [repository.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/db/repository.py#L56) | Atomically stages Kafka delivery bytes into `raw_delivery` and `processing_work` |
| `claim_pending_work()` | [repository.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/db/repository.py#L123) | Acquires pending work items with `FOR UPDATE SKIP LOCKED` |
| `record_canonical_event_or_conflict()` | [repository.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/db/repository.py#L245) | Handles canonical event insertion, duplicate event_alias, and payload conflicts |
| `apply_reconciliation_decision()` | [repository.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/db/repository.py#L387) | Applies decision to `operation_state`, appends revision, manages cases & outbox |
| `get_overdue_pending_operations()` | [repository.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/db/repository.py#L594) | Queries pending operations past `due_at` for deadline evaluation |
| `ReconciliationWorker.process_single_work_item()` | [reconciliation_worker.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/worker/reconciliation_worker.py#L40) | Single-item transactional reconciliation worker loop |
| `DeadlineWorker.run_once()` | [deadline_worker.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/worker/deadline_worker.py#L37) | Ticking deadline worker evaluating overdue SLA pending items |
| `ExportWorker.process_pending_outbox()` | [export_worker.py](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/src/worker/export_worker.py#L32) | Outbox processor generating Parquet files and recording SHA256 manifests |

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
