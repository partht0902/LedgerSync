"""
Comprehensive End-to-End Local Demonstration and Integration Script.
Exercises full payment reconciliation flow, deadline timeouts, late arrival resolutions,
duplicate delivery idempotency, outbox Parquet exports, and recovery handling.
"""

import json
import logging
import os
import sys
import time
from datetime import datetime, timedelta, timezone

from src.contracts.events import SourceEventPayload, SourceSystem, OperationType
from src.contracts.state import RuleConfig, MatchStatus, BreakType
from src.db.connection import get_db_connection, transaction
from src.db.repository import init_db, insert_raw_delivery
from src.worker.reconciliation_worker import ReconciliationWorker
from src.worker.deadline_worker import DeadlineWorker
from src.worker.export_worker import ExportWorker
from src.batch.report_runner import run_daily_close_report
from src.batch.dq_checks import run_quality_gates

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("demo_e2e")


def run_e2e_demonstration():
    logger.info("==================================================================")
    logger.info("⚡ STARTING LEDGERSYNC v2.0 LOCAL END-TO-END DEMONSTRATION")
    logger.info("==================================================================")

    # 1. Initialize DB Schema (fresh database for demo run)
    if os.path.exists("ledgersync_local.db"):
        try:
            os.remove("ledgersync_local.db")
        except Exception:
            pass

    from src.db.repository import init_db, reset_test_database_safely

    with get_db_connection() as conn:
        init_db(conn)
        reset_test_database_safely(conn)
    logger.info("✓ Disposable test database schema initialized and safely reset.")


    rule_config = RuleConfig(pending_sla_seconds=10) # 10s fast SLA window
    rec_worker = ReconciliationWorker(rule_config=rule_config)
    deadline_worker = DeadlineWorker(rule_config=rule_config)
    export_worker = ExportWorker()

    base_time = datetime.now(timezone.utc)

    # ------------------------------------------------------------------
    # STEP 1: Known Matching Payment (Ledger POSTED + Gateway SUCCESS)
    # ------------------------------------------------------------------
    logger.info("\n--- STEP 1: Processing Known Matching Payment (TXN-MATCH-001) ---")
    
    ledger_evt_1 = SourceEventPayload(
        schema_version=1,
        event_id="evt-l-101",
        source_system=SourceSystem.LEDGER,
        bank_id="DEMO_BANK",
        channel="SIMULATED_UPI",
        txn_ref="TXN-MATCH-001",
        operation_id="PAYMENT",
        operation_type=OperationType.PAYMENT,
        source_version=1,
        event_type="STATE_UPDATE",
        source_status="POSTED",
        amount_minor=150000,
        currency="INR",
        event_time=base_time,
        produced_at=base_time,
    )

    gateway_evt_1 = SourceEventPayload(
        schema_version=1,
        event_id="evt-g-101",
        source_system=SourceSystem.GATEWAY,
        bank_id="DEMO_BANK",
        channel="SIMULATED_UPI",
        txn_ref="TXN-MATCH-001",
        operation_id="PAYMENT",
        operation_type=OperationType.PAYMENT,
        source_version=1,
        event_type="STATE_UPDATE",
        source_status="SUCCESS",
        amount_minor=150000,
        currency="INR",
        event_time=base_time + timedelta(seconds=1),
        produced_at=base_time + timedelta(seconds=1),
    )

    with transaction() as conn:
        insert_raw_delivery(conn, "default", "ledger.postings", 0, 101, base_time, ledger_evt_1.model_dump_json().encode("utf-8"))
        insert_raw_delivery(conn, "default", "gateway.callbacks", 0, 101, base_time, gateway_evt_1.model_dump_json().encode("utf-8"))

    processed = rec_worker.run_once(limit=10, evaluation_time=base_time + timedelta(seconds=2))
    logger.info(f"Reconciliation Worker processed {processed} events for TXN-MATCH-001")

    # Verify matching status
    with transaction() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT match_status, current_revision FROM operation_state WHERE txn_ref = 'TXN-MATCH-001';")
            op_row = cur.fetchone()
            assert op_row["match_status"] == "MATCHED", f"Expected MATCHED, got {op_row['match_status']}"
            logger.info(f"✓ Operation State: {op_row['match_status']} (Revision {op_row['current_revision']})")

    # Export Parquet Archive
    exported_count = export_worker.process_pending_outbox()
    logger.info(f"✓ Export Worker processed {exported_count} outbox items to Parquet archive.")

    # ------------------------------------------------------------------
    # STEP 2: Missing Counterpart & SLA Deadline Expiration
    # ------------------------------------------------------------------
    logger.info("\n--- STEP 2: Missing Counterpart & Deadline Timeout (TXN-LATE-002) ---")

    ledger_evt_2 = SourceEventPayload(
        schema_version=1,
        event_id="evt-l-202",
        source_system=SourceSystem.LEDGER,
        bank_id="DEMO_BANK",
        channel="SIMULATED_UPI",
        txn_ref="TXN-LATE-002",
        operation_id="PAYMENT",
        operation_type=OperationType.PAYMENT,
        source_version=1,
        event_type="STATE_UPDATE",
        source_status="POSTED",
        amount_minor=250000,
        currency="INR",
        event_time=base_time,
        produced_at=base_time,
    )

    with transaction() as conn:
        insert_raw_delivery(conn, "default", "ledger.postings", 0, 102, base_time, ledger_evt_2.model_dump_json().encode("utf-8"))

    rec_worker.run_once(limit=10, evaluation_time=base_time + timedelta(seconds=2))

    with transaction() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT match_status FROM operation_state WHERE txn_ref = 'TXN-LATE-002';")
            assert cur.fetchone()["match_status"] == "PENDING_COUNTERPART"
            logger.info("✓ Status correctly set to PENDING_COUNTERPART before SLA deadline.")

    # Advance clock past 10s SLA (evaluation at +15s), stop source traffic, run Deadline Worker
    logger.info("Stopping source traffic; running Deadline Worker after SLA expiration (+15s)...")
    eval_late = base_time + timedelta(seconds=15)
    deadline_count = deadline_worker.run_once(limit=10, evaluation_time=eval_late)

    with transaction() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT match_status, primary_reason FROM operation_state WHERE txn_ref = 'TXN-LATE-002';")
            op_row = cur.fetchone()
            assert op_row["match_status"] == "BREAK"
            logger.info(f"✓ Deadline Worker correctly updated status to BREAK ({op_row['primary_reason']})")

            cur.execute("SELECT status, break_type FROM exception_case WHERE operation_key LIKE '%%TXN-LATE-002%%';")
            case_row = cur.fetchone()
            assert case_row and case_row["status"] == "OPEN"
            logger.info(f"✓ Exception Case opened: {case_row['break_type']} (Status: {case_row['status']})")

    # ------------------------------------------------------------------
    # STEP 3: Late Counterpart Arrival & Case Resolution
    # ------------------------------------------------------------------
    logger.info("\n--- STEP 3: Late Counterpart Arrival & Resolution (TXN-LATE-002) ---")

    gateway_evt_2 = SourceEventPayload(
        schema_version=1,
        event_id="evt-g-202",
        source_system=SourceSystem.GATEWAY,
        bank_id="DEMO_BANK",
        channel="SIMULATED_UPI",
        txn_ref="TXN-LATE-002",
        operation_id="PAYMENT",
        operation_type=OperationType.PAYMENT,
        source_version=1,
        event_type="STATE_UPDATE",
        source_status="SUCCESS",
        amount_minor=250000,
        currency="INR",
        event_time=base_time + timedelta(seconds=20),
        produced_at=base_time + timedelta(seconds=20),
    )

    with transaction() as conn:
        insert_raw_delivery(conn, "default", "gateway.callbacks", 0, 102, base_time + timedelta(seconds=20), gateway_evt_2.model_dump_json().encode("utf-8"))

    rec_worker.run_once(limit=10, evaluation_time=base_time + timedelta(seconds=22))

    with transaction() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT match_status, current_revision FROM operation_state WHERE txn_ref = 'TXN-LATE-002';")
            op_row = cur.fetchone()
            assert op_row["match_status"] == "MATCHED"
            logger.info(f"✓ Late arrival resolved status to MATCHED (Revision {op_row['current_revision']})")

            cur.execute("SELECT status FROM exception_case WHERE operation_key LIKE '%%TXN-LATE-002%%';")
            case_row = cur.fetchone()
            assert case_row["status"] == "RESOLVED"
            logger.info("✓ Exception Case updated to RESOLVED")

            # Check revision audit history
            cur.execute("SELECT revision_number, match_status FROM reconciliation_revision WHERE operation_key LIKE '%%TXN-LATE-002%%' ORDER BY revision_number ASC;")
            revs = cur.fetchall()
            logger.info(f"✓ Preserved Full Revision History: {[dict(r) for r in revs]}")
            assert len(revs) >= 3 # Rev 1: PENDING_COUNTERPART, Rev 2: BREAK, Rev 3: MATCHED

    # ------------------------------------------------------------------
    # STEP 4: Duplicate Delivery Idempotency
    # ------------------------------------------------------------------
    logger.info("\n--- STEP 4: Duplicate Delivery Idempotency Test ---")

    with transaction() as conn:
        dup_delivery_id = insert_raw_delivery(conn, "default", "ledger.postings", 0, 101, base_time, ledger_evt_1.model_dump_json().encode("utf-8"))
        assert dup_delivery_id is None # Duplicate Kafka offset rejected by ON CONFLICT DO NOTHING
        logger.info("✓ Duplicate raw delivery offset correctly rejected with zero duplicate insertion")

    # ------------------------------------------------------------------
    # STEP 5: Daily Close Batch Report & Quality Gates
    # ------------------------------------------------------------------
    logger.info("\n--- STEP 5: Daily Close Batch Snapshot & Quality Gates ---")

    run_id = run_daily_close_report(datetime.now(timezone.utc).strftime("%Y-%m-%d"))
    logger.info(f"✓ Materialized Daily Close Snapshot Run ID: {run_id}")

    dq_passed = run_quality_gates(run_id)
    assert dq_passed is True
    logger.info("✓ Data Quality Gates PASSED for daily report run.")

    logger.info("\n==================================================================")
    logger.info("🎉 LEDGERSYNC v2.0 DEMONSTRATION COMPLETED SUCCESSFULLY!")
    logger.info("==================================================================")


if __name__ == "__main__":
    run_e2e_demonstration()
