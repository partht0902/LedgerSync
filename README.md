# Orbit 05 — current UI

Run `python launch_ui.py` and open http://localhost:8520. See [INSTALL_UI.md](INSTALL_UI.md) for preview and live database setup. Look for ORBIT / 05: the SCS-inspired dark workspace with an animated abstract orbit. This is the dedicated frontend; older Streamlit instructions below are historical.

---

> **UI redesign:** Start with [INSTALL_UI.md](INSTALL_UI.md). Current UI behavior and verification are recorded in DEC-021 and the top of context.md.

# ⚡ LedgerSync v2.0 - Near-Real-Time Payment Reconciliation Platform

> **Status**: Production-grade Spec v2.0 Implementation  
> **Core Stack**: Python 3.11+, PySpark, Apache Kafka, PostgreSQL 17, Apache Airflow, Streamlit, PyArrow/Parquet  
> **Authoritative Documentation**: [decisionl.md](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/decisionl.md) | [context.md](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/context.md) | [flow.md](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/flow.md) | [AGENTS.md](file:///C:/Users/Parth/.gemini/antigravity-ide/scratch/ledgersync/AGENTS.md)

---

## 1. Overview & Problem Framing

In modern financial architecture, two independent systems record the truth for every payment transaction:
1. **Bank Internal Ledger**: Posts accounting debit/credit records.
2. **Payment Gateway / Switch**: Emits webhook callbacks describing network execution.

While both sides should agree on amount, currency, status, and time, real-world distributed networks experience **producer retries (duplicate events)**, **batch delays (late callbacks)**, **status mismatches**, and **unilateral reversals**. 

**LedgerSync** is an enterprise reconciliation and exception investigation platform that continuously proves the two sides agree in near-real-time, automatically detects missing counterparts, manages operational exception lifecycles, and provides auditable historical evidence.

---

## 2. High-Level Architecture

```
┌────────────────────────┐        ┌────────────────────────┐
│  Ledger Posting Feed   │        │ Gateway Callback Feed  │
│  (Event Simulator)     │        │  (Event Simulator)     │
└───────────┬────────────┘        └───────────┬────────────┘
            │ produce                         │ produce
            ▼                                 ▼
┌───────────────────────── Apache Kafka ──────────────────────────┐
│ topic: ledger.postings                  topic: gateway.callbacks│
└─────────────────────────────┬───────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│ PySpark Structured Streaming Ingestion Pipeline                  │
│ - Preserves raw Kafka bytes, offsets & metadata                 │
│ - At-least-once bulk ingestion into Postgres raw_delivery       │
└─────────────────────────────┬───────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────────┐
│ PostgreSQL (Authoritative Operational Store)                    │
│ - raw_delivery & processing_work queues                         │
│ - canonical_event (deduped & normalized)                        │
│ - operation_state (pessimistic row locking: FOR UPDATE)         │
│ - reconciliation_revision (immutable decision log)            │
│ - exception_case (operational breaks management)                │
└──────────────┬──────────────────────────────┬───────────────────┘
               │                              │
               ▼                              ▼
┌─────────────────────────────┐  ┌────────────────────────────────┐
│ Transactional Worker Pool   │  │ Deadline Worker                │
│ - Pure reducer evaluate()   │  │ - Ticks every N seconds        │
│ - Source version precedence │  │ - Detects overdue SLA pending  │
│ - Reversal linkage          │  │   items past due_at deadline   │
└──────────────┬──────────────┘  └────────────────┬───────────────┘
               │                                  │
               └──────────────────┬───────────────┘
                                  │
                                  ▼
┌─────────────────────────────────────────────────────────────────┐
│ Export Worker & Outbox Pattern                                  │
│ - Writes Parquet archives to S3 / Local Object Storage          │
│ - Verifies SHA256 checksums & updates export_manifest           │
└─────────────────────────────────────────────────────────────────┘
         │                                       │
         ▼                                       ▼
┌─────────────────────────────┐        ┌──────────────────────────┐
│ Streamlit UI Dashboard      │        │ Airflow Daily Close DAG  │
│ - Exception queue workflow  │        │ - Daily close snapshot   │
│ - Transaction evidence timeline│      │ - Data quality gates     │
└─────────────────────────────┘        └──────────────────────────┘
```

---

## 3. Tech Stack & Purpose

| Component | Technology | Purpose |
| :--- | :--- | :--- |
| **Event Transport** | Apache Kafka | Immutable log buffer for posting and callback streams |
| **Ingestion Engine** | PySpark Structured Streaming | High-throughput distributed ingestion to Postgres raw queue |
| **Operational Authority** | PostgreSQL 17 | Primary operational store for evidence, state, locking & revision logs |
| **State Reducer** | Pure Python Engine | Deterministic, side-effect-free reconciliation matching rules |
| **Worker Execution** | Python `psycopg3` | Pessimistic locking (`FOR UPDATE SKIP LOCKED`) & transactional state updates |
| **Deadline Ticker** | Python Deadline Worker | SLA expiration detector for pending operations during idle stream traffic |
| **Batch Orchestration**| Apache Airflow | Daily close snapshots, Data Quality gate verification, and SLA aging |
| **Investigation UI** | Streamlit | Real-time operations dashboard and transaction timeline audit interface |
| **Object Export** | PyArrow / Parquet | Durable transactional outbox archive to S3 object storage |

---

## 4. Key Architectural Decisions (ADR Summary)

* **ADR 001 — Postgres as Operational Authority**: Eliminates stream-stream outer join watermark drops. Spark streams raw events into Postgres `raw_delivery`, where transactional worker loops reduce state cleanly.
* **ADR 002 — Business Reconciliation Grain**: Composite key `(bank_id, channel, txn_ref, operation_id)` where `operation_id = PAYMENT` or linked `REVERSAL`. `event_date` is omitted to prevent midnight boundary failures.
* **ADR 003 — Integer Minor Units**: Money amounts are strictly 64-bit integers (e.g. INR 1,250.00 = `125000` paise). Float arithmetic is forbidden.
* **ADR 004 — Identity Hierarchy**:
  1. *Delivery*: `(topic, partition, offset)` - tracked in `raw_delivery`.
  2. *Event*: `(source_system, event_id)` - tracked in `canonical_event`.
  3. *Business Version*: `(source_system, reconciliation_key, source_version)` - version precedence.
* **ADR 005 — Version Precedence**: Highest `source_version` for a source system wins. Late higher versions supersede earlier breaks while preserving historical decisions in `reconciliation_revision`.
* **ADR 006 — Deadline Clock**: `due_at` timestamp triggers `MISSING_GATEWAY` or `MISSING_LEDGER` breaks via a background `DeadlineWorker` even when stream traffic is idle.

---

## 5. How It Handles the Hard Parts

### 1. Producer Retries & Network Duplicates
- **Duplicate Delivery**: Same Kafka offset re-sent during Spark retry is ignored idempotently (`ON CONFLICT DO NOTHING`).
- **Duplicate Event ID**: Identical business payload under existing `event_id` is recorded in `event_alias` with zero extra business revisions.
- **Conflicting Event ID**: Re-used `event_id` with differing payload is quarantined into `event_conflict` and triggers `BLOCKED_DATA_QUALITY`.

### 2. Late-Arriving Data & SLA Deadlines
- When only one side arrives, the operation state is set to `PENDING_COUNTERPART` with `due_at = first_seen_at + pending_sla_seconds`.
- If counterpart arrives before `due_at`, the operation transitions smoothly to `MATCHED`.
- If deadline expires, the `DeadlineWorker` updates match status to `BREAK` (`MISSING_GATEWAY` or `MISSING_LEDGER`) and opens an `exception_case`.
- If counterpart arrives hours later, the break is resolved, updating the status to `MATCHED` while retaining full audit trail.

### 3. Reversals & Corrections
- Full reversals are represented as distinct linked operations (`operation_id = REV-01`, `original_operation_id = PAYMENT`).
- A higher `source_version` correction on a payment re-evaluates linked reversals automatically.

---

## 6. Local Setup & Quickstart Guide

### Prerequisites
- Python 3.11+
- Docker & Docker Compose
- PostgreSQL 17 (or run via Docker Compose)

### 1. Installation & Environment Setup
```bash
git clone https://github.com/your-username/ledgersync.git
cd ledgersync

# Install Python dependencies
pip install -r requirements.txt
```

### 2. Start Services via Docker Compose
```bash
docker-compose up -d
```

### 3. Initialize Database Schema
```bash
python -c "from src.db.connection import get_db_connection; from src.db.repository import init_db; init_db(get_db_connection().__enter__())"
```

### 4. Run Automated Test Suite
```bash
python -m pytest tests/
```

### 5. Launch Workers & Simulators
```bash
# Start Reconciliation Worker
python -m src.worker.reconciliation_worker

# Start Deadline Worker (in separate terminal)
python -m src.worker.deadline_worker

# Run Synthetic Simulators
python -m src.simulators.ledger_generator
python -m src.simulators.gateway_generator
```

### 6. Launch Streamlit UI
```bash
streamlit run src/ui/app.py
```
Open **http://localhost:8501** in your browser to view the interactive investigation dashboard.

---

## 7. Data Model Overview

### Core PostgreSQL Tables
- `raw_delivery`: Ingested raw Kafka bytes, timestamps, partitions, and offsets.
- `processing_work`: Work item queue claimed by workers with `FOR UPDATE SKIP LOCKED`.
- `canonical_event`: Normalized accepted source events.
- `operation_state`: Current operational status, selected versions, `due_at` timestamps, and lock target.
- `reconciliation_revision`: Immutable audit history of every classification decision.
- `exception_case`: Operational break queue with SLA tracking and assignment workflow.
- `export_outbox` & `export_manifest`: Transactional outbox for Parquet exports.
- `reconciliation_run` & `report_result`: Daily close batch report snapshots.

---

## 8. Interview & Demo Talking Points

> *"LedgerSync compares bank internal ledger postings against payment gateway callbacks in near-real-time. Rather than relying on stream-stream outer joins in Spark which lose late data past watermarks, I designed Postgres as the authoritative operational store using pessimistic row locking and pure state reduction.*  
>  
> *I separated delivery identity from event identity and business versioning, ensuring network retries cause zero duplicate financial effects. Deadline workers monitor pending SLAs even during idle traffic, while transactional outboxes export durable Parquet manifests to S3. The platform includes full reversal matching, Airflow daily close snapshots with Great Expectations quality gates, and a Streamlit timeline investigation UI."*
