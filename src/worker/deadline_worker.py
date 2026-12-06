"""
Deadline worker process that periodically checks overdue pending operations.
Triggers MISSING_LEDGER or MISSING_GATEWAY breaks past SLA even during idle streams.
"""

import logging
import time
from datetime import datetime, timezone
from typing import Optional, Dict, Any

from src.contracts.state import RuleConfig
from src.db.connection import transaction
from src.db.repository import (
    get_overdue_pending_operations,
    lock_operation_state,
    get_accepted_events_for_operation,
    get_validation_conflicts_for_operation,
    apply_reconciliation_decision,
)
from src.engine.reducer import evaluate

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("deadline_worker")


class DeadlineWorker:
    def __init__(
        self,
        worker_id: str = "deadline-worker-1",
        rule_config: Optional[RuleConfig] = None,
        poll_interval_seconds: float = 2.0,
    ):
        self.worker_id = worker_id
        self.rule_config = rule_config or RuleConfig()
        self.poll_interval_seconds = poll_interval_seconds

    def run_once(self, limit: int = 10, evaluation_time: Optional[datetime] = None) -> int:
        """
        Polls overdue pending operations and updates their status if SLA has expired.
        Returns count of operations evaluated.
        """
        if evaluation_time is None:
            evaluation_time = datetime.now(timezone.utc)

        with transaction() as conn:
            overdue_ops = get_overdue_pending_operations(conn, evaluation_time, limit=limit)

            if not overdue_ops:
                return 0

            evaluated_count = 0
            for op in overdue_ops:
                op_key = op["operation_key"]
                bank_id = op["bank_id"]
                channel = op["channel"]
                txn_ref = op["txn_ref"]
                operation_id = op["operation_id"]

                # Lock operation state row
                lock_operation_state(conn, op_key)

                # Fetch accepted events & conflicts
                accepted_events = get_accepted_events_for_operation(conn, bank_id, channel, txn_ref, operation_id)
                conflicts = get_validation_conflicts_for_operation(conn, bank_id, channel, txn_ref, operation_id)

                # Re-evaluate logic with current evaluation_time
                decision = evaluate(accepted_events, conflicts, self.rule_config, evaluation_time)

                # Apply decision update
                new_rev = apply_reconciliation_decision(conn, op_key, decision, accepted_events)
                logger.info(f"Deadline evaluated {op_key} -> Status: {decision.match_status.value} (Break: {decision.break_type})")
                evaluated_count += 1

            return evaluated_count


if __name__ == "__main__":
    worker = DeadlineWorker()
    logger.info("Starting Deadline Worker loop...")
    while True:
        count = worker.run_once(limit=10)
        if count == 0:
            time.sleep(worker.poll_interval_seconds)
