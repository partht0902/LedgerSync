# LedgerSync v2.0 — UI Redesign Source Code Handoff Guide (`UI_HANDOFF.md`)

Welcome to the LedgerSync UI Redesign Handoff package. This document summarizes the frontend architecture, data bindings, startup procedures, offline preview capabilities, and key source files to assist with redesigning the operations interface.

---

## 1. Current UI Architecture & Four Core Screens

The UI entry point is **[src/ui/app.py](file:///src/ui/app.py)**, built using **Streamlit 1.63** with custom CSS styling inspired by the Tubik Fintech Dashboard reference system (supporting dynamic **Dark Mode** and **Light Mode** themes).

The application consists of four primary operational screens:

1. **📊 Overview Dashboard**:
   - Header with environment information, system time (UTC), and manual refresh trigger.
   - Four Tubik-style metric cards: **Total Operations**, **Matched Rate %**, **Active Exceptions**, and **Pending SLA Window**.
   - Match Status Distribution bar chart and Recent Reconciliation Activity log.
   - Dynamic **Service Health Panel** checking live PostgreSQL, worker execution, and 24-hour Kafka delivery streams (`OPERATIONAL`, `IDLE`, or `DEGRADED`).

2. **🚨 Exception Queue**:
   - Search input for transaction references and operation keys.
   - Dropdown filter pills for Break Type (`ALL`, `MISSING_GATEWAY`, `AMOUNT_MISMATCH`, etc.) and Workflow Status (`ALL`, `OPEN`, `ACKNOWLEDGED`, `RESOLVED`).
   - Exception case table showing Case ID, Txn Ref, Break Type, Status badge, Amount in INR, SLA Expiry (`opened_at`), and Resolution Timestamp (`resolved_at`).
   - Interactive **Case Adjudication Panel** for reviewing exception details, entering notes, and updating workflow status with live PostgreSQL persistence.

3. **🔍 Transaction Timeline Audit**:
   - Summary Banner showing status badge (`MATCHED`, `BREAK`, `PENDING`), operation key, primary decision reason, reconciled amount, and timestamp grid (`First Seen`, `Pending Since`, `Due At`, `Last Updated`).
   - Chronological **Step Node Revision Log** displaying stored decision revisions (`Rev 1`, `Rev 2`, `Rev 3`), rules hash, and input fingerprints.
   - Side-by-side **Canonical Evidence Panels** detailing Ledger System and Gateway Switch events, amounts, versions, event times, delivery IDs, topics, partitions, and offsets.

4. **📈 Batch Reports & Replay**:
   - Reconciliation Run Snapshots table displaying daily close runs, business dates, completion status (`COMPLETED`), and quality gate results (`PASSED`).
   - Report Snapshot Inspector displaying detailed `report_result` rows with working **`📥 Download Report CSV`** button (`st.download_button`).
   - **Rule Version Backfill Panel** invoking `src.batch.backfill.run_rule_backfill_comparison()`, running dry-run candidate rule logic across historical transactions without mutating live operational tables.

---

## 2. Data Bindings & Backend Functions

* **Database Connection**: Configured via environment variable `DATABASE_URL` (default: `postgresql://postgres:postgres@localhost:5433/ledgersync`).
* **Data Fetching**: Utility function `fetch_db_data(query, params)` queries PostgreSQL tables using `psycopg3` dictionary row mapping and formats `uuid.UUID` objects as clean hex strings.
* **Tables Queried**:
  - `operation_state`: Authoritative state for payment keys.
  - `reconciliation_revision`: Immutable decision log (`revision_number` 1, 2, 3...).
  - `exception_case` & `exception_audit`: Payment break workflow queue and resolution trail.
  - `canonical_event` & `raw_delivery`: Ingested event evidence and Kafka delivery metadata.
  - `reconciliation_run` & `report_result`: Daily close batch snapshots and quality gate records.
* **Backend Functions Invoked**:
  - `check_system_health()`: Dynamic ping check on DB, worker activity, and raw delivery logs.
  - `run_rule_backfill_comparison(rules_version)`: Non-mutating rule evaluation engine in `src/batch/backfill.py`.

---

## 3. Runtime Versions & Local Startup Commands

### Recommended Runtime Environment
* **Python**: Python 3.10+ (or Python 3.14)
* **Streamlit**: 1.63.0+
* **PostgreSQL**: PostgreSQL 16 or 17 (Running on host port 5433 or 5432)
* **Kafka**: Confluent CP-Kafka 7.5.0
* **Airflow**: Apache Airflow 2.8.1

### Local Startup Command (PowerShell)
```powershell
$env:DATABASE_URL="postgresql://postgres:postgres@localhost:5433/ledgersync"
python -m streamlit run src/ui/app.py --server.port=8501 --server.address=0.0.0.0
```

* **Local Application URL**: [http://localhost:8501](http://localhost:8501)

---

## 4. Offline UI Preview Mode (No Live Database Required)

If PostgreSQL is not running locally, setting `OFFLINE_DEMO=true` or launching `src/ui/app.py` directly causes `fetch_db_data()` to automatically load synthetic preview data from **`tests/fixtures/sample_ui_preview_data.json`**.

This synthetic fixture includes:
- `MATCHED` transaction (`TXN-DEMO-001`) with complete 3-step revision history (`Rev 1: PENDING`, `Rev 2: BREAK`, `Rev 3: MATCHED`).
- `PENDING_COUNTERPART` transaction (`TXN-DEMO-002`) awaiting counterpart callback.
- `MISSING_GATEWAY_BREAK` transaction (`TXN-DEMO-003`) with an active `OPEN` exception case.
- `COMPLETED` reconciliation run snapshot (`0635d5be-a297-4c30-8d1c-f0720312e4ca`).

---

## 5. Most Relevant Source Files for UI Redesign

| Relative File Path | Description / Role in UI Redesign |
| :--- | :--- |
| **`src/ui/app.py`** | Main Streamlit UI entry point containing page layout, CSS theme injection, navigation, and component rendering. |
| **`tests/fixtures/sample_ui_preview_data.json`** | Synthetic offline preview data covering matched, pending, break, and resolved cases. |
| **`docs/screenshots/`** | Visual reference screenshots of Dark and Light modes (`overview_dark_mode.png`, `overview_light_mode.png`, etc.). |
| **`src/contracts/events.py`** & **`src/contracts/state.py`** | Pydantic data schemas defining event payloads, operation state, and decision structures. |
| **`src/db/repository.py`** | Database DAO functions for operations, revisions, cases, and raw delivery logs. |
| **`src/batch/backfill.py`** | Dry-run rule comparison engine invoked by the Replay panel. |
| **`.env.example`** | Environment configuration template with placeholders. |
