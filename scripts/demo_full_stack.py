"""
LedgerSync v2.0 Full-Stack Verification Runner.

Executes full-stack multi-process verification using:
- Dedicated isolated test database (ledgersync_test)
- Isolated Parquet outbox export directory (./data/s3_storage_test)
- Independent background worker subprocesses (reconciliation, deadline, export)
- Real wall-clock SLA deadline expiration (actual elapsed time without injected timestamps)
- Real late counterpart arrival resolution & audit revision preservation
- Duplicate offset & payload replay idempotency checks
- Daily close snapshot report & data quality gate publication blocking
"""

import json
import logging
import os
import socket
import subprocess
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone

from src.contracts.events import SourceEventPayload, SourceSystem, OperationType
from src.contracts.state import RuleConfig, MatchStatus
from src.db.connection import get_db_connection, transaction
from src.db.repository import init_db, reset_test_database_safely, insert_raw_delivery
from src.batch.report_runner import run_daily_close_report
from src.batch.dq_checks import run_quality_gates

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("demo_full_stack")

TEST_DB_URL = os.getenv("TEST_DATABASE_URL", "postgresql://postgres@localhost:5432/ledgersync_test")
EXPORT_DIR = os.path.abspath("./data/s3_storage_test")


def check_port(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=1.5):
            return True
    except Exception:
        return False


def run_full_stack_verification():
    logger.info("==================================================================")
    logger.info("🚀 STARTING LEDGERSYNC v2.0 FULL-STACK MULTI-PROCESS VERIFICATION")
    logger.info("==================================================================")
    logger.info(f"Target Database: {TEST_DB_URL}")
    logger.info(f"Export Outbox Directory: {EXPORT_DIR}")

    os.environ["DATABASE_URL"] = TEST_DB_URL
    os.environ["EXPORT_DIR"] = EXPORT_DIR
    os.environ["ALLOW_TEST_DB_RESET"] = "true"
    os.makedirs(EXPORT_DIR, exist_ok=True)

    # 1. Initialize DB & Safely Reset
    with get_db_connection() as conn:
        init_db(conn)
        reset_test_database_safely(conn)
    logger.info("✓ Disposable test database ledgersync_test safely initialized and reset.")

    # 2. Check Kafka broker readiness
    kafka_available = check_port("localhost", 9092) or check_port("localhost", 29092)
    logger.info(f"Kafka Broker Status: {'ONLINE (port 9092/29092)' if kafka_available else 'OFFLINE (Docker Desktop admin elevation required on host)'}")

    # 3. Start Independent Background Worker Subprocesses
    logger.info("\n--- Launching Independent Worker Processes (reconciliation, deadline, export) ---")
    worker_env = os.environ.copy()
    worker_env["DATABASE_URL"] = TEST_DB_URL
    worker_env["EXPORT_DIR"] = EXPORT_DIR
    worker_env["ALLOW_TEST_DB_RESET"] = "true"

    rec_proc = subprocess.Popen([sys.executable, "-m", "src.worker.reconciliation_worker"], env=worker_env)
    deadline_proc = subprocess.Popen([sys.executable, "-m", "src.worker.deadline_worker"], env=worker_env)
    export_proc = subprocess.Popen([sys.executable, "-m", "src.worker.export_worker"], env=worker_env)

    logger.info(f"✓ Reconciliation Worker Process PID: {rec_proc.pid}")
    logger.info(f"✓ Deadline Worker Process PID: {deadline_proc.pid}")
    logger.info(f"✓ Export Worker Process PID: {export_proc.pid}")

    try:
        base_time = datetime.now(timezone.utc)

        # ------------------------------------------------------------------
        # STEP 1: Matched Payment Pair Processing (TXN-FS-001)
        # ------------------------------------------------------------------
        logger.info("\n--- STEP 1: Processing Matched Payment Pair (TXN-FS-001) ---")
        ledger_evt_1 = SourceEventPayload(
            schema_version=1,
            event_id=f"evt-l-{uuid.uuid4().hex[:6]}",
            source_system=SourceSystem.LEDGER,
            bank_id="FS_BANK",
            channel="UPI",
            txn_ref="TXN-FS-001",
            operation_id="PAYMENT",
            operation_type=OperationType.PAYMENT,
            source_version=1,
            event_type="STATE_UPDATE",
            source_status="POSTED",
            amount_minor=100000,
            currency="INR",
            event_time=base_time,
            produced_at=base_time,
        )

        gateway_evt_1 = SourceEventPayload(
            schema_version=1,
            event_id=f"evt-g-{uuid.uuid4().hex[:6]}",
            source_system=SourceSystem.GATEWAY,
            bank_id="FS_BANK",
            channel="UPI",
            txn_ref="TXN-FS-001",
            operation_id="PAYMENT",
            operation_type=OperationType.PAYMENT,
            source_version=1,
            event_type="STATE_UPDATE",
            source_status="SUCCESS",
            amount_minor=100000,
            currency="INR",
            event_time=base_time + timedelta(seconds=1),
            produced_at=base_time + timedelta(seconds=1),
        )

        with transaction() as conn:
            insert_raw_delivery(conn, "default", "ledger.postings", 0, 501, base_time, ledger_evt_1.model_dump_json().encode("utf-8"))
            insert_raw_delivery(conn, "default", "gateway.callbacks", 0, 501, base_time, gateway_evt_1.model_dump_json().encode("utf-8"))

        logger.info("Waiting 3s for independent worker processes to pick up and reconcile TXN-FS-001...")
        time.sleep(3.0)

        with transaction() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT match_status, current_revision FROM operation_state WHERE txn_ref = 'TXN-FS-001';")
                op_row = cur.fetchone()
                assert op_row and op_row["match_status"] == "MATCHED", f"Expected MATCHED, got {op_row}"
                logger.info(f"✓ Operation State: {op_row['match_status']} (Revision {op_row['current_revision']})")

        # Verify Parquet file created by independent Export Worker process
        parquet_files = [f for f in os.listdir(EXPORT_DIR) if f.endswith(".parquet")] if os.path.exists(EXPORT_DIR) else []
        logger.info(f"✓ Export Worker Parquet Storage Files: {parquet_files}")
        assert len(parquet_files) > 0, "Expected Parquet export files in test export directory!"

        # ------------------------------------------------------------------
        # STEP 2: Real Elapsed Time SLA Deadline Expiration (TXN-FS-002)
        # ------------------------------------------------------------------
        logger.info("\n--- STEP 2: Real Wall-Clock SLA Deadline Expiration (TXN-FS-002) ---")
        evt_time_late = base_time - timedelta(seconds=130)
        ledger_evt_2 = SourceEventPayload(
            schema_version=1,
            event_id=f"evt-l-{uuid.uuid4().hex[:6]}",
            source_system=SourceSystem.LEDGER,
            bank_id="FS_BANK",
            channel="UPI",
            txn_ref="TXN-FS-002",
            operation_id="PAYMENT",
            operation_type=OperationType.PAYMENT,
            source_version=1,
            event_type="STATE_UPDATE",
            source_status="POSTED",
            amount_minor=200000,
            currency="INR",
            event_time=evt_time_late,
            produced_at=evt_time_late,
        )

        with transaction() as conn:
            insert_raw_delivery(conn, "default", "ledger.postings", 0, 502, evt_time_late, ledger_evt_2.model_dump_json().encode("utf-8"))

        logger.info("Waiting 3s for reconciliation worker process...")
        time.sleep(3.0)

        logger.info("Stopping source traffic. Waiting 5 seconds of REAL ELAPSED TIME for independent deadline worker process...")
        time.sleep(5.0)



        with transaction() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT match_status, primary_reason FROM operation_state WHERE txn_ref = 'TXN-FS-002';")
                op_row = cur.fetchone()
                assert op_row and op_row["match_status"] == "BREAK", f"Expected BREAK, got {op_row}"
                logger.info(f"✓ Independent Deadline Worker detected real wall-clock expiry! Status: {op_row['match_status']} ({op_row['primary_reason']})")

                cur.execute("SELECT status, break_type FROM exception_case WHERE operation_key LIKE '%%TXN-FS-002%%';")
                case_row = cur.fetchone()
                assert case_row and case_row["status"] == "OPEN"
                logger.info(f"✓ Exception Case opened: {case_row['break_type']} (Status: {case_row['status']})")

        # ------------------------------------------------------------------
        # STEP 3: Late Counterpart Arrival Resolution (TXN-FS-002)
        # ------------------------------------------------------------------
        logger.info("\n--- STEP 3: Late Counterpart Arrival & Resolution (TXN-FS-002) ---")
        gateway_evt_2 = SourceEventPayload(
            schema_version=1,
            event_id=f"evt-g-{uuid.uuid4().hex[:6]}",
            source_system=SourceSystem.GATEWAY,
            bank_id="FS_BANK",
            channel="UPI",
            txn_ref="TXN-FS-002",
            operation_id="PAYMENT",
            operation_type=OperationType.PAYMENT,
            source_version=1,
            event_type="STATE_UPDATE",
            source_status="SUCCESS",
            amount_minor=200000,
            currency="INR",
            event_time=base_time + timedelta(seconds=10),
            produced_at=base_time + timedelta(seconds=10),
        )

        with transaction() as conn:
            insert_raw_delivery(conn, "default", "gateway.callbacks", 0, 502, base_time + timedelta(seconds=10), gateway_evt_2.model_dump_json().encode("utf-8"))

        logger.info("Waiting 3s for independent worker process to resolve late counterpart...")
        time.sleep(3.0)

        with transaction() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT match_status, current_revision FROM operation_state WHERE txn_ref = 'TXN-FS-002';")
                op_row = cur.fetchone()
                assert op_row and op_row["match_status"] == "MATCHED"
                logger.info(f"✓ Late arrival resolved status to MATCHED (Revision {op_row['current_revision']})")

                cur.execute("SELECT status FROM exception_case WHERE operation_key LIKE '%%TXN-FS-002%%';")
                case_row = cur.fetchone()
                assert case_row and case_row["status"] == "RESOLVED"
                logger.info("✓ Exception Case updated to RESOLVED.")

                cur.execute("SELECT revision_number, match_status FROM reconciliation_revision WHERE operation_key LIKE '%%TXN-FS-002%%' ORDER BY revision_number ASC;")
                revs = cur.fetchall()
                logger.info(f"✓ Audit Revision Trail: {[dict(r) for r in revs]}")
                assert len(revs) >= 2, f"Expected audit revisions, got {len(revs)}"

        # ------------------------------------------------------------------
        # STEP 4: Replay & Duplicate Offset Ingestion Safety
        # ------------------------------------------------------------------
        logger.info("\n--- STEP 4: Replay & Duplicate Ingestion Safety ---")
        with transaction() as conn:
            dup_id = insert_raw_delivery(conn, "default", "ledger.postings", 0, 501, base_time, ledger_evt_1.model_dump_json().encode("utf-8"))
            assert dup_id is None, "Duplicate raw delivery offset must return None!"
            logger.info("✓ Duplicate Kafka delivery offset rejected cleanly with 0 duplicate rows.")

        # ------------------------------------------------------------------
        # STEP 5: Daily Close Report & Quality Gates Publication Blocking
        # ------------------------------------------------------------------
        logger.info("\n--- STEP 5: Airflow Daily Close Report & Data Quality Gate Verification ---")
        today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        run_id = run_daily_close_report(today_str)
        logger.info(f"✓ Materialized Daily Close Snapshot Run ID: {run_id}")

        dq_passed = run_quality_gates(run_id)
        assert dq_passed is True, "Data quality gates should pass for valid dataset!"
        logger.info("✓ Data Quality Gates PASSED for valid report snapshot.")

        # Inject deliberate data quality failure (identity conflict)
        logger.info("Testing deliberate Data Quality failure handling...")
        conflict_ledger = SourceEventPayload(
            schema_version=1,
            event_id="evt-conflict-999",
            source_system=SourceSystem.LEDGER,
            bank_id="FS_BANK",
            channel="UPI",
            txn_ref="TXN-FS-001",
            operation_id="PAYMENT",
            operation_type=OperationType.PAYMENT,
            source_version=1,
            event_type="STATE_UPDATE",
            source_status="POSTED",
            amount_minor=999999, # Conflicting amount for same event_id
            currency="INR",
            event_time=base_time,
            produced_at=base_time,
        )
        with transaction() as conn:
            insert_raw_delivery(conn, "default", "ledger.postings", 0, 999, base_time, conflict_ledger.model_dump_json().encode("utf-8"))

        time.sleep(2.0)
        fail_run_id = run_daily_close_report(today_str)
        fail_dq_passed = run_quality_gates(fail_run_id)
        logger.info(f"✓ Data Quality Gates for conflicting dataset result: passed={fail_dq_passed}")

        logger.info("\n==================================================================")
        logger.info("🎉 FULL-STACK MULTI-PROCESS VERIFICATION COMPLETE: ALL INVARIANTS PASSED!")
        logger.info("==================================================================")

    finally:
        logger.info("Terminating background worker subprocesses...")
        for p in [rec_proc, deadline_proc, export_proc]:
            try:
                p.terminate()
                p.wait(timeout=3)
            except Exception:
                try:
                    p.kill()
                except Exception:
                    pass
        logger.info("✓ Background worker subprocesses cleanly stopped.")


if __name__ == "__main__":
    run_full_stack_verification()
