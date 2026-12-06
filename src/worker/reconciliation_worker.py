"""
Transactional worker process for reconciling incoming events from processing_work.
"""

import json
import logging
import time
from datetime import datetime, timezone
from typing import Optional, Dict, Any

from src.contracts.events import SourceEventPayload
from src.contracts.state import RuleConfig
from src.db.connection import transaction
from src.db.repository import (
    claim_pending_work,
    ensure_operation_state,
    lock_operation_state,
    record_canonical_event_or_conflict,
    get_accepted_events_for_operation,
    get_validation_conflicts_for_operation,
    apply_reconciliation_decision,
)
from src.engine.reducer import evaluate

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("reconciliation_worker")


class ReconciliationWorker:
    def __init__(
        self,
        worker_id: str = "worker-1",
        rule_config: Optional[RuleConfig] = None,
        poll_interval_seconds: float = 1.0,
    ):
        self.worker_id = worker_id
        self.rule_config = rule_config or RuleConfig()
        self.poll_interval_seconds = poll_interval_seconds

    def process_single_work_item(self, work_item: Dict[str, Any], evaluation_time: Optional[datetime] = None) -> bool:
        """
        Processes a single work item inside a single PostgreSQL transaction.
        Returns True on success, False on failure.
        """
        if evaluation_time is None:
            evaluation_time = datetime.now(timezone.utc)

        work_id = str(work_item["work_id"])
        delivery_id = str(work_item["delivery_id"])
        payload_bytes = work_item["payload_bytes"]

        with transaction() as conn:
            # 1. Parse payload bytes
            try:
                payload_dict = json.loads(payload_bytes.decode("utf-8"))
                event = SourceEventPayload.model_validate(payload_dict)
            except Exception as e:
                logger.error(f"Failed to parse payload for delivery {delivery_id}: {e}")
                # Record quarantine
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO quarantine (delivery_id, error_code, error_details)
                        VALUES (%s, 'INVALID_PAYLOAD', %s);
                        """,
                        (delivery_id, str(e)),
                    )
                    cur.execute(
                        """
                        UPDATE raw_delivery SET disposition = 'QUARANTINED', error_message = %s WHERE delivery_id = %s;
                        """,
                        (str(e), delivery_id),
                    )
                    cur.execute(
                        """
                        UPDATE processing_work SET status = 'FAILED', error_log = %s, updated_at = CURRENT_TIMESTAMP WHERE work_id = %s;
                        """,
                        (str(e), work_id),
                    )
                return False

            # 2. Ensure operation state placeholder exists
            op_key = ensure_operation_state(
                conn,
                bank_id=event.bank_id,
                channel=event.channel,
                txn_ref=event.txn_ref,
                operation_id=event.operation_id,
                operation_type=event.operation_type.value,
                original_operation_id=event.original_operation_id,
                first_seen_at=event.event_time,
                pending_sla_seconds=self.rule_config.pending_sla_seconds,
            )

            # 3. Lock operation state row
            lock_operation_state(conn, op_key)

            # 4. Record canonical event or conflict
            canonical_id, conflict_or_alias_id = record_canonical_event_or_conflict(conn, delivery_id, event)

            # 5. Fetch accepted events & conflicts for operation
            accepted_events = get_accepted_events_for_operation(
                conn, event.bank_id, event.channel, event.txn_ref, event.operation_id
            )
            conflicts = get_validation_conflicts_for_operation(
                conn, event.bank_id, event.channel, event.txn_ref, event.operation_id
            )

            # 6. Evaluate pure reduction logic
            decision = evaluate(accepted_events, conflicts, self.rule_config, evaluation_time)

            # 7. Apply decision & commit state update
            new_rev = apply_reconciliation_decision(conn, op_key, decision, accepted_events, work_id=work_id)
            
            logger.info(f"Processed event {event.event_id} for key {op_key} -> Status: {decision.match_status.value} (Rev {new_rev})")
            return True

    def run_once(self, limit: int = 10, evaluation_time: Optional[datetime] = None) -> int:
        """
        Polls and processes up to `limit` pending work items.
        Returns count of items processed.
        """
        with transaction() as conn:
            claimed_items = claim_pending_work(conn, self.worker_id, limit=limit)

        if not claimed_items:
            return 0

        processed_count = 0
        for item in claimed_items:
            try:
                success = self.process_single_work_item(item, evaluation_time=evaluation_time)
                if success:
                    processed_count += 1
            except Exception as e:
                logger.error(f"Error processing work item {item.get('work_id')}: {e}", exc_info=True)

        return processed_count


if __name__ == "__main__":
    worker = ReconciliationWorker()
    logger.info("Starting Reconciliation Worker loop...")
    while True:
        count = worker.run_once(limit=10)
        if count == 0:
            time.sleep(worker.poll_interval_seconds)
