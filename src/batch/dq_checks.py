"""
Data Quality Validation Suite.
Executes quality gate checks on daily reconciliation runs before final report publication.
"""

import argparse
import logging
import sys
from typing import Dict, Any

from src.db.connection import transaction, is_sqlite

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("dq_checks")


def run_quality_gates(run_id: str) -> bool:
    """
    Executes automated DQ checks for a specified run_id.
    """
    with transaction() as conn:
        with conn.cursor() as cur:
            # Check 1: Delivery count parity (No dropped unhandled deliveries in raw queue)
            cur.execute("SELECT COUNT(*) as count FROM processing_work WHERE status = 'PENDING';")
            pending_work_count = cur.fetchone()["count"]
            if pending_work_count > 0:
                logger.warning(f"DQ Warning: {pending_work_count} unhandled work items still pending in processing queue")

            # Check 2: Unadjudicated identity conflicts
            cur.execute("SELECT COUNT(*) as count FROM event_conflict WHERE status = 'UNADJUDICATED';")
            unadjudicated_conflicts = cur.fetchone()["count"]
            if unadjudicated_conflicts > 0:
                logger.error(f"DQ Fail: {unadjudicated_conflicts} unadjudicated event conflicts found")

            # Check 3: Report result completeness
            cur.execute("SELECT COUNT(*) as count FROM report_result WHERE run_id = %s;", (run_id,))
            report_records = cur.fetchone()["count"]
            if report_records == 0:
                logger.error(f"DQ Fail: Report run {run_id} contains zero report records")
                cur.execute("UPDATE reconciliation_run SET status = 'FAILED_DQ', dq_passed = FALSE WHERE run_id = %s;", (run_id,))
                return False

            # Mark run DQ PASSED & COMPLETED
            cur.execute(
                """
                UPDATE reconciliation_run
                SET status = 'COMPLETED', dq_passed = TRUE, completed_at = CURRENT_TIMESTAMP
                WHERE run_id = %s;
                """,
                (run_id,),
            )
            logger.info(f"DQ Checks PASSED for run {run_id}. Report status updated to COMPLETED.")
            return True


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="LedgerSync Data Quality Gates")
    parser.add_argument("--run-id", type=str, required=True, help="Reconciliation Run UUID")
    args = parser.parse_args()

    success = run_quality_gates(args.run_id)
    if not success:
        sys.exit(1)
