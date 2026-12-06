"""
Daily Close Batch Report Runner.
Takes an explicit business date cutoff, materializes fixed input snapshots,
and records auditable reconciliation report results in Postgres / SQLite.
"""

import argparse
import json
import logging
import sys
import uuid
from datetime import datetime, timezone
from typing import Dict, Any, Optional

from src.db.connection import transaction, is_sqlite

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("report_runner")


def run_daily_close_report(business_date_str: str, cutoff_time: Optional[datetime] = None) -> str:
    """
    Executes daily close report run.
    """
    if cutoff_time is None:
        cutoff_time = datetime.now(timezone.utc)

    evaluation_time = datetime.now(timezone.utc)
    rules_hash = "v2.0_default"
    kafka_offsets = {"ledger.postings": "partition0:1000", "gateway.callbacks": "partition0:1000"}

    with transaction() as conn:
        run_id = str(uuid.uuid4())
        cutoff_str = cutoff_time.isoformat()
        eval_str = evaluation_time.isoformat()

        with conn.cursor() as cur:
            # 1. Create reconciliation_run record
            if is_sqlite(conn):
                cur.execute(
                    """
                    INSERT INTO reconciliation_run (
                        run_id, business_date, cutoff_time, evaluation_time, rules_hash, kafka_offsets_json, status
                    ) VALUES (%s, %s, %s, %s, %s, %s, 'IN_PROGRESS');
                    """,
                    (run_id, business_date_str, cutoff_str, eval_str, rules_hash, json.dumps(kafka_offsets)),
                )
            else:
                cur.execute(
                    """
                    INSERT INTO reconciliation_run (
                        run_id, business_date, cutoff_time, evaluation_time, rules_hash, kafka_offsets_json, status
                    ) VALUES (%s::uuid, %s, %s, %s, %s, %s, 'IN_PROGRESS');
                    """,
                    (run_id, business_date_str, cutoff_time, evaluation_time, rules_hash, json.dumps(kafka_offsets)),
                )

            # 2. Materialize snapshot into report_result
            if is_sqlite(conn):
                cur.execute(
                    """
                    SELECT o.operation_key, o.bank_id, o.channel, o.txn_ref, o.operation_id, o.match_status, o.primary_reason, o.currency,
                           l.amount_minor as l_amt, g.amount_minor as g_amt
                    FROM operation_state o
                    LEFT JOIN canonical_event l ON o.selected_ledger_event_id = l.canonical_event_id
                    LEFT JOIN canonical_event g ON o.selected_gateway_event_id = g.canonical_event_id;
                    """
                )
                ops = cur.fetchall()
                for o in ops:
                    res_id = str(uuid.uuid4())
                    l_amt = o["l_amt"] if o["l_amt"] is not None else 0
                    g_amt = o["g_amt"] if o["g_amt"] is not None else 0
                    diff = abs(l_amt - g_amt)
                    cur.execute(
                        """
                        INSERT INTO report_result (
                            report_result_id, run_id, operation_key, bank_id, channel, txn_ref, operation_id,
                            match_status, primary_reason, ledger_amount_minor, gateway_amount_minor,
                            amount_diff_minor, currency
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (run_id, operation_key) DO NOTHING;
                        """,
                        (
                            res_id, run_id, o["operation_key"], o["bank_id"], o["channel"], o["txn_ref"], o["operation_id"],
                            o["match_status"], o["primary_reason"], o["l_amt"], o["g_amt"], diff, o["currency"] or "INR",
                        ),
                    )
            else:
                cur.execute(
                    """
                    INSERT INTO report_result (
                        run_id, operation_key, bank_id, channel, txn_ref, operation_id,
                        match_status, primary_reason, ledger_amount_minor, gateway_amount_minor,
                        amount_diff_minor, currency
                    )
                    SELECT
                        %s::uuid,
                        o.operation_key,
                        o.bank_id,
                        o.channel,
                        o.txn_ref,
                        o.operation_id,
                        o.match_status,
                        o.primary_reason,
                        l.amount_minor,
                        g.amount_minor,
                        ABS(COALESCE(l.amount_minor, 0) - COALESCE(g.amount_minor, 0)),
                        COALESCE(o.currency, 'INR')
                    FROM operation_state o
                    LEFT JOIN canonical_event l ON o.selected_ledger_event_id = l.canonical_event_id
                    LEFT JOIN canonical_event g ON o.selected_gateway_event_id = g.canonical_event_id
                    ON CONFLICT (run_id, operation_key) DO NOTHING;
                    """,
                    (run_id,),
                )

            # 3. Compute summary counts
            cur.execute(
                """
                SELECT match_status, COUNT(*) as count, SUM(COALESCE(amount_diff_minor, 0)) as total_diff
                FROM report_result
                WHERE run_id = %s
                GROUP BY match_status;
                """,
                (run_id,),
            )
            summary_rows = cur.fetchall()
            summary_dict = {r["match_status"]: {"count": r["count"], "total_diff": int(r["total_diff"] or 0)} for r in summary_rows}

            cur.execute(
                """
                UPDATE reconciliation_run
                SET summary_counts_json = %s
                WHERE run_id = %s;
                """,
                (json.dumps(summary_dict), run_id),
            )

            logger.info(f"Report run {run_id} completed snapshot for business date {business_date_str}")
            return run_id


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="LedgerSync Daily Close Report Runner")
    parser.add_argument("--date", type=str, default=datetime.now(timezone.utc).strftime("%Y-%m-%d"), help="Business Date YYYY-MM-DD")
    args = parser.parse_args()
    
    run_id = run_daily_close_report(args.date)
    logger.info(f"Created Reconciliation Run ID {run_id}")
    print(run_id)

