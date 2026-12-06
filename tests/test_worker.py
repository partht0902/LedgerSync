"""
Integration tests for worker execution, transaction boundaries, and deadline evaluation (Gate 2).
"""

from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch
import pytest

from src.contracts.events import SourceEventPayload, SourceSystem, OperationType
from src.contracts.state import RuleConfig, MatchStatus, BreakType
from src.worker.reconciliation_worker import ReconciliationWorker
from src.worker.deadline_worker import DeadlineWorker


@pytest.fixture
def sample_ledger_event():
    return SourceEventPayload(
        schema_version=1,
        event_id="evt-ledger-101",
        source_system=SourceSystem.LEDGER,
        bank_id="DEMO_BANK",
        channel="SIMULATED_UPI",
        txn_ref="TXN-101",
        operation_id="PAYMENT",
        operation_type=OperationType.PAYMENT,
        source_version=1,
        event_type="STATE_UPDATE",
        source_status="POSTED",
        amount_minor=50000,
        currency="INR",
        event_time=datetime(2026, 9, 6, 10, 0, 0, tzinfo=timezone.utc),
        produced_at=datetime(2026, 9, 6, 10, 0, 2, tzinfo=timezone.utc),
    )


@pytest.fixture
def sample_gateway_event():
    return SourceEventPayload(
        schema_version=1,
        event_id="evt-gateway-101",
        source_system=SourceSystem.GATEWAY,
        bank_id="DEMO_BANK",
        channel="SIMULATED_UPI",
        txn_ref="TXN-101",
        operation_id="PAYMENT",
        operation_type=OperationType.PAYMENT,
        source_version=1,
        event_type="STATE_UPDATE",
        source_status="SUCCESS",
        amount_minor=50000,
        currency="INR",
        event_time=datetime(2026, 9, 6, 10, 0, 1, tzinfo=timezone.utc),
        produced_at=datetime(2026, 9, 6, 10, 0, 2, tzinfo=timezone.utc),
    )


def test_reconciliation_worker_process_single_item(sample_ledger_event):
    worker = ReconciliationWorker(rule_config=RuleConfig(pending_sla_seconds=60))

    raw_json = sample_ledger_event.model_dump_json().encode("utf-8")
    work_item = {
        "work_id": "work-uuid-1",
        "delivery_id": "deliv-uuid-1",
        "payload_bytes": raw_json,
    }

    mock_conn = MagicMock()

    with patch("src.worker.reconciliation_worker.transaction") as mock_tx, \
         patch("src.worker.reconciliation_worker.ensure_operation_state") as mock_ensure, \
         patch("src.worker.reconciliation_worker.lock_operation_state"), \
         patch("src.worker.reconciliation_worker.record_canonical_event_or_conflict") as mock_rec, \
         patch("src.worker.reconciliation_worker.get_accepted_events_for_operation") as mock_get_events, \
         patch("src.worker.reconciliation_worker.get_validation_conflicts_for_operation", return_value=[]), \
         patch("src.worker.reconciliation_worker.apply_reconciliation_decision") as mock_apply:
        
        mock_tx.return_value.__enter__.return_value = mock_conn
        mock_ensure.return_value = "DEMO_BANK:SIMULATED_UPI:TXN-101:PAYMENT"
        mock_rec.return_value = ("canon-uuid-1", None)
        
        # Mock event record return
        mock_get_events.return_value = [
            MagicMock(
                canonical_event_id="canon-uuid-1",
                source_system="LEDGER",
                event_id="evt-ledger-101",
                source_version=1,
                canonical_status="SUCCEEDED",
                amount_minor=50000,
                currency="INR",
                event_time=datetime(2026, 9, 6, 10, 0, 0, tzinfo=timezone.utc),
                operation_type="PAYMENT",
            )
        ]
        
        eval_time = datetime(2026, 9, 6, 10, 0, 10, tzinfo=timezone.utc)
        success = worker.process_single_work_item(work_item, evaluation_time=eval_time)

        assert success is True
        mock_apply.assert_called_once()
        decision_arg = mock_apply.call_args[0][2]
        assert decision_arg.match_status == MatchStatus.PENDING_COUNTERPART


def test_deadline_worker_evaluates_overdue_pending():
    deadline_worker = DeadlineWorker(rule_config=RuleConfig(pending_sla_seconds=60))

    mock_conn = MagicMock()
    overdue_item = {
        "operation_key": "DEMO_BANK:SIMULATED_UPI:TXN-101:PAYMENT",
        "bank_id": "DEMO_BANK",
        "channel": "SIMULATED_UPI",
        "txn_ref": "TXN-101",
        "operation_id": "PAYMENT",
        "due_at": datetime(2026, 9, 6, 10, 1, 0, tzinfo=timezone.utc),
        "pending_since": datetime(2026, 9, 6, 10, 0, 0, tzinfo=timezone.utc),
    }

    with patch("src.worker.deadline_worker.transaction") as mock_tx, \
         patch("src.worker.deadline_worker.get_overdue_pending_operations", return_value=[overdue_item]), \
         patch("src.worker.deadline_worker.lock_operation_state"), \
         patch("src.worker.deadline_worker.get_accepted_events_for_operation") as mock_get_events, \
         patch("src.worker.deadline_worker.get_validation_conflicts_for_operation", return_value=[]), \
         patch("src.worker.deadline_worker.apply_reconciliation_decision") as mock_apply:

        mock_tx.return_value.__enter__.return_value = mock_conn
        mock_get_events.return_value = [
            MagicMock(
                canonical_event_id="canon-uuid-1",
                source_system="LEDGER",
                event_id="evt-ledger-101",
                source_version=1,
                canonical_status="SUCCEEDED",
                amount_minor=50000,
                currency="INR",
                event_time=datetime(2026, 9, 6, 10, 0, 0, tzinfo=timezone.utc),
                operation_type="PAYMENT",
            )
        ]

        # Evaluation time at 10:02:00 (past 10:01:00 deadline)
        eval_time = datetime(2026, 9, 6, 10, 2, 0, tzinfo=timezone.utc)
        count = deadline_worker.run_once(limit=10, evaluation_time=eval_time)

        assert count == 1
        mock_apply.assert_called_once()
        decision_arg = mock_apply.call_args[0][2]
        assert decision_arg.match_status == MatchStatus.BREAK
        assert decision_arg.break_type == BreakType.MISSING_GATEWAY
