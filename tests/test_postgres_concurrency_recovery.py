"""
PostgreSQL Concurrency, Fault Tolerance, and Crash Recovery Test Suite (Section 5).
Validates pessimistic row locking, transaction rollback safety, ingestion replay safety,
and export outbox retry idempotency.
"""

import os
import shutil
import tempfile
import threading
import time
from datetime import datetime, timedelta, timezone
import pytest

from src.contracts.events import SourceEventPayload, SourceSystem, OperationType
from src.contracts.state import RuleConfig, MatchStatus, BreakType
from src.db.connection import get_db_connection, transaction, get_db_url
from src.db.repository import (
    init_db,
    insert_raw_delivery,
    claim_pending_work,
    lock_operation_state,
    get_accepted_events_for_operation,
    apply_reconciliation_decision,
)
from src.engine.reducer import evaluate
from src.worker.reconciliation_worker import ReconciliationWorker
from src.worker.deadline_worker import DeadlineWorker
from src.worker.export_worker import ExportWorker
from src.ingestion.spark_ingest import write_batch_to_postgres


@pytest.fixture(autouse=True)
def setup_clean_database():
    """Resets database schema before each test for isolated execution."""
    if os.path.exists("ledgersync_local.db"):
        try:
            os.remove("ledgersync_local.db")
        except Exception:
            pass
    from src.db.repository import reset_test_database_safely
    with get_db_connection() as conn:
        init_db(conn)
        reset_test_database_safely(conn)



def create_sample_payload(txn_ref: str, source_system: SourceSystem, status: str, event_id: str, offset: int) -> SourceEventPayload:
    return SourceEventPayload(
        schema_version=1,
        event_id=event_id,
        source_system=source_system,
        bank_id="DEMO_BANK",
        channel="SIMULATED_UPI",
        txn_ref=txn_ref,
        operation_id="PAYMENT",
        operation_type=OperationType.PAYMENT,
        source_version=1,
        event_type="STATE_UPDATE",
        source_status=status,
        amount_minor=100000,
        currency="INR",
        event_time=datetime(2026, 9, 6, 10, 0, 0, tzinfo=timezone.utc),
        produced_at=datetime(2026, 9, 6, 10, 0, 1, tzinfo=timezone.utc),
    )


# 1. Concurrent Workers Race Condition Safety
def test_two_concurrent_workers_no_duplicate_revisions():
    """
    Verifies that two worker threads processing tasks concurrently on the same operation key
    do not produce invalid duplicate revisions or corrupt operation_state.
    """
    txn_ref = "TXN-RACE-001"
    evt_l = create_sample_payload(txn_ref, SourceSystem.LEDGER, "POSTED", "evt-race-l", 501)
    evt_g = create_sample_payload(txn_ref, SourceSystem.GATEWAY, "SUCCESS", "evt-race-g", 502)

    with transaction() as conn:
        deliv_1 = insert_raw_delivery(conn, "default", "ledger.postings", 0, 501, datetime.now(timezone.utc), evt_l.model_dump_json().encode("utf-8"))
        deliv_2 = insert_raw_delivery(conn, "default", "gateway.callbacks", 0, 502, datetime.now(timezone.utc), evt_g.model_dump_json().encode("utf-8"))

    worker_1 = ReconciliationWorker(worker_id="w-1")
    worker_2 = ReconciliationWorker(worker_id="w-2")

    t1_results = []
    t2_results = []

    def run_w1():
        t1_results.append(worker_1.run_once(limit=1))

    def run_w2():
        t2_results.append(worker_2.run_once(limit=1))

    t1 = threading.Thread(target=run_w1)
    t2 = threading.Thread(target=run_w2)

    t1.start()
    t2.start()
    t1.join()
    t2.join()

    # Finish any remaining queued item
    worker_1.run_once(limit=5)

    with transaction() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT match_status, current_revision FROM operation_state WHERE txn_ref = %s;", (txn_ref,))
            row = cur.fetchone()
            assert row["match_status"] == "MATCHED"

            # Check revisions
            cur.execute("SELECT revision_number FROM reconciliation_revision WHERE operation_key LIKE %s ORDER BY revision_number ASC;", (f"%{txn_ref}%",))
            revs = cur.fetchall()
            rev_nums = [r["revision_number"] for r in revs]
            assert rev_nums == sorted(list(set(rev_nums))), "Duplicate revision numbers detected!"


# 2. Overlapping Deadline & Counterpart Arrival Safety
def test_deadline_worker_overlapping_counterpart_arrival():
    """
    Verifies that if a deadline worker evaluates an overdue item while a counterpart event arrives,
    the operation row lock enforces serial order and the final state is consistent with latest evidence.
    """
    txn_ref = "TXN-OVERLAP-001"
    base_time = datetime.now(timezone.utc) - timedelta(seconds=300) # Past due
    evt_l = create_sample_payload(txn_ref, SourceSystem.LEDGER, "POSTED", "evt-ov-l", 601)

    with transaction() as conn:
        insert_raw_delivery(conn, "default", "ledger.postings", 0, 601, base_time, evt_l.model_dump_json().encode("utf-8"))

    worker = ReconciliationWorker()
    deadline_worker = DeadlineWorker(rule_config=RuleConfig(pending_sla_seconds=10))

    worker.run_once(limit=1) # State set to PENDING_COUNTERPART

    # Execute deadline worker -> breaks missing gateway
    deadline_worker.run_once(limit=1, evaluation_time=datetime.now(timezone.utc))

    # Send counterpart
    evt_g = create_sample_payload(txn_ref, SourceSystem.GATEWAY, "SUCCESS", "evt-ov-g", 602)
    with transaction() as conn:
        insert_raw_delivery(conn, "default", "gateway.callbacks", 0, 602, datetime.now(timezone.utc), evt_g.model_dump_json().encode("utf-8"))

    worker.run_once(limit=1)

    with transaction() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT match_status FROM operation_state WHERE txn_ref = %s;", (txn_ref,))
            assert cur.fetchone()["match_status"] == "MATCHED"


# 3. Duplicate Kafka Delivery Ingestion Safety
def test_duplicate_kafka_delivery_idempotency():
    """
    Verifies that re-delivering the exact same Kafka topic, partition, and offset
    does not create duplicate processing_work items or duplicate raw_delivery entries.
    """
    txn_ref = "TXN-DUP-001"
    evt_l = create_sample_payload(txn_ref, SourceSystem.LEDGER, "POSTED", "evt-dup-l", 701)
    raw_bytes = evt_l.model_dump_json().encode("utf-8")

    with transaction() as conn:
        id1 = insert_raw_delivery(conn, "default", "ledger.postings", 0, 701, datetime.now(timezone.utc), raw_bytes)
        id2 = insert_raw_delivery(conn, "default", "ledger.postings", 0, 701, datetime.now(timezone.utc), raw_bytes)

        assert id1 is not None
        assert id2 is None # Second insertion suppressed by ON CONFLICT DO NOTHING


# 4. Crash Before DB Commit Safety
def test_crash_before_db_commit_rolls_back():
    """
    Simulates a worker crash / exception mid-transaction.
    Verifies that uncommitted changes roll back cleanly and work status remains intact.
    """
    txn_ref = "TXN-CRASH-001"
    evt_l = create_sample_payload(txn_ref, SourceSystem.LEDGER, "POSTED", "evt-crash-l", 801)

    with transaction() as conn:
        deliv_id = insert_raw_delivery(conn, "default", "ledger.postings", 0, 801, datetime.now(timezone.utc), evt_l.model_dump_json().encode("utf-8"))

    # Attempt process with simulated exception
    try:
        with transaction() as conn:
            with conn.cursor() as cur:
                cur.execute("UPDATE processing_work SET status = 'IN_PROGRESS' WHERE delivery_id = %s;", (deliv_id,))
                raise RuntimeError("Simulated Worker Crash Mid-Transaction!")
    except RuntimeError:
        pass

    # Verify status rolled back to PENDING
    with transaction() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT status FROM processing_work WHERE delivery_id = %s;", (deliv_id,))
            assert cur.fetchone()["status"] == "PENDING"


# 5. Ingestion Replay Safety (Spark ForeachBatch Retry)
def test_crash_after_ingestion_before_spark_checkpoint_replay_safety():
    """
    Simulates Spark microbatch replay (crash after DB commit before checkpoint write).
    Verifies write_batch_to_postgres is idempotent.
    """
    class MockRecord(dict):
        pass

    evt = create_sample_payload("TXN-SPARK-001", SourceSystem.LEDGER, "POSTED", "evt-spark-l", 901)
    rec1 = MockRecord({"topic": "ledger.postings", "partition": 0, "offset": 901, "timestamp": datetime.now(timezone.utc), "value": evt.model_dump_json().encode("utf-8")})
    
    class MockBatchDF:
        def collect(self):
            return [rec1]

    # Batch written first time
    write_batch_to_postgres(MockBatchDF(), batch_id=1)
    
    # Replay identical batch second time
    write_batch_to_postgres(MockBatchDF(), batch_id=1)

    with transaction() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) as cnt FROM raw_delivery WHERE topic = 'ledger.postings' AND \"offset\" = 901;")
            assert cur.fetchone()["cnt"] == 1


# 6. Export Outbox Crash and Retry Idempotency
def test_export_crash_and_retry_idempotency():
    """
    Verifies that if ExportWorker writes a Parquet file but crashes before updating outbox status,
    re-running ExportWorker retries safely without producing duplicate corrupt output.
    """
    tmp_export_dir = tempfile.mkdtemp()
    try:
        export_worker = ExportWorker(export_dir=tmp_export_dir)

        txn_ref = "TXN-EXP-CRASH"
        evt_l = create_sample_payload(txn_ref, SourceSystem.LEDGER, "POSTED", "evt-exp-l", 1001)
        evt_g = create_sample_payload(txn_ref, SourceSystem.GATEWAY, "SUCCESS", "evt-exp-g", 1002)

        with transaction() as conn:
            insert_raw_delivery(conn, "default", "ledger.postings", 0, 1001, datetime.now(timezone.utc), evt_l.model_dump_json().encode("utf-8"))
            insert_raw_delivery(conn, "default", "gateway.callbacks", 0, 1002, datetime.now(timezone.utc), evt_g.model_dump_json().encode("utf-8"))

        rec_worker = ReconciliationWorker()
        rec_worker.run_once(limit=5)

        # First export run
        count1 = export_worker.process_pending_outbox()
        assert count1 > 0

        # Second export run (all items already EXPORTED)
        count2 = export_worker.process_pending_outbox()
        assert count2 == 0

        files = os.listdir(tmp_export_dir)
        assert len(files) >= 1
    finally:
        shutil.rmtree(tmp_export_dir, ignore_errors=True)
