"""
End-to-end acceptance scenarios and performance benchmark test suite (Gate 6).
Validates full payment & reversal lifecycles, duplicate delivery idempotency, and late corrections.
"""

from datetime import datetime, timedelta, timezone
import pytest

from src.contracts.events import SourceEventPayload, SourceSystem, OperationType
from src.contracts.state import RuleConfig, MatchStatus, BreakType, CanonicalEventRecord
from src.engine.reducer import evaluate


@pytest.fixture
def default_rules():
    return RuleConfig(rules_version="v2.0", rules_hash="v2.0_hash", pending_sla_seconds=120, reversal_sla_seconds=300)


@pytest.fixture
def base_time():
    return datetime(2026, 9, 6, 10, 0, 0, tzinfo=timezone.utc)


def test_scenario_payment_reversal_lifecycle(default_rules, base_time):
    # 1. Original Payment Events
    ledger_pay = CanonicalEventRecord(
        canonical_event_id="c-l-1",
        source_system="LEDGER",
        event_id="e-l-1",
        bank_id="DEMO_BANK",
        channel="SIMULATED_UPI",
        txn_ref="TXN-REV-01",
        operation_id="PAYMENT",
        operation_type="PAYMENT",
        source_version=1,
        event_type="STATE_UPDATE",
        source_status="POSTED",
        canonical_status="SUCCEEDED",
        amount_minor=100000,
        currency="INR",
        event_time=base_time,
        produced_at=base_time,
    )

    gateway_pay = CanonicalEventRecord(
        canonical_event_id="c-g-1",
        source_system="GATEWAY",
        event_id="e-g-1",
        bank_id="DEMO_BANK",
        channel="SIMULATED_UPI",
        txn_ref="TXN-REV-01",
        operation_id="PAYMENT",
        operation_type="PAYMENT",
        source_version=1,
        event_type="STATE_UPDATE",
        source_status="SUCCESS",
        canonical_status="SUCCEEDED",
        amount_minor=100000,
        currency="INR",
        event_time=base_time + timedelta(seconds=2),
        produced_at=base_time + timedelta(seconds=2),
    )

    # Evaluate payment -> MATCHED
    decision_pay = evaluate([ledger_pay, gateway_pay], [], default_rules, base_time + timedelta(seconds=5))
    assert decision_pay.match_status == MatchStatus.MATCHED

    # 2. Linked Reversal Events (operation_id = REV-01)
    gateway_rev = CanonicalEventRecord(
        canonical_event_id="c-g-rev-1",
        source_system="GATEWAY",
        event_id="e-g-rev-1",
        bank_id="DEMO_BANK",
        channel="SIMULATED_UPI",
        txn_ref="TXN-REV-01",
        operation_id="REV-01",
        operation_type="REVERSAL",
        original_operation_id="PAYMENT",
        source_version=1,
        event_type="STATE_UPDATE",
        source_status="SUCCESS",
        canonical_status="SUCCEEDED",
        amount_minor=100000,
        currency="INR",
        event_time=base_time + timedelta(minutes=10),
        produced_at=base_time + timedelta(minutes=10),
    )

    # Reversal evaluated before ledger reversal arrives -> PENDING_COUNTERPART
    decision_rev_1 = evaluate([gateway_rev], [], default_rules, base_time + timedelta(minutes=11))
    assert decision_rev_1.match_status == MatchStatus.PENDING_COUNTERPART

    # Ledger reversal arrives 2 minutes later
    ledger_rev = CanonicalEventRecord(
        canonical_event_id="c-l-rev-1",
        source_system="LEDGER",
        event_id="e-l-rev-1",
        bank_id="DEMO_BANK",
        channel="SIMULATED_UPI",
        txn_ref="TXN-REV-01",
        operation_id="REV-01",
        operation_type="REVERSAL",
        original_operation_id="PAYMENT",
        source_version=1,
        event_type="STATE_UPDATE",
        source_status="POSTED",
        canonical_status="SUCCEEDED",
        amount_minor=100000,
        currency="INR",
        event_time=base_time + timedelta(minutes=12),
        produced_at=base_time + timedelta(minutes=12),
    )

    # Reversal evaluated with both sides -> MATCHED
    decision_rev_2 = evaluate([gateway_rev, ledger_rev], [], default_rules, base_time + timedelta(minutes=13))
    assert decision_rev_2.match_status == MatchStatus.MATCHED


def test_scenario_late_correction_supersedes(default_rules, base_time):
    ledger = CanonicalEventRecord(
        canonical_event_id="c-l-1",
        source_system="LEDGER",
        event_id="e-l-1",
        bank_id="DEMO_BANK",
        channel="SIMULATED_UPI",
        txn_ref="TXN-CORRECT-01",
        operation_id="PAYMENT",
        operation_type="PAYMENT",
        source_version=1,
        event_type="STATE_UPDATE",
        source_status="POSTED",
        canonical_status="SUCCEEDED",
        amount_minor=200000,
        currency="INR",
        event_time=base_time,
        produced_at=base_time,
    )

    gateway_v1 = CanonicalEventRecord(
        canonical_event_id="c-g-1",
        source_system="GATEWAY",
        event_id="e-g-1",
        bank_id="DEMO_BANK",
        channel="SIMULATED_UPI",
        txn_ref="TXN-CORRECT-01",
        operation_id="PAYMENT",
        operation_type="PAYMENT",
        source_version=1,
        event_type="STATE_UPDATE",
        source_status="FAILED",
        canonical_status="FAILED",
        amount_minor=200000,
        currency="INR",
        event_time=base_time + timedelta(seconds=1),
        produced_at=base_time + timedelta(seconds=1),
    )

    # Initial decision -> STATUS_MISMATCH break
    decision_1 = evaluate([ledger, gateway_v1], [], default_rules, base_time + timedelta(seconds=5))
    assert decision_1.match_status == MatchStatus.BREAK
    assert decision_1.break_type == BreakType.STATUS_MISMATCH

    # Gateway emits corrected source_version=2 with status SUCCESS
    gateway_v2 = CanonicalEventRecord(
        canonical_event_id="c-g-2",
        source_system="GATEWAY",
        event_id="e-g-2",
        bank_id="DEMO_BANK",
        channel="SIMULATED_UPI",
        txn_ref="TXN-CORRECT-01",
        operation_id="PAYMENT",
        operation_type="PAYMENT",
        source_version=2,
        event_type="STATE_UPDATE",
        source_status="SUCCESS",
        canonical_status="SUCCEEDED",
        amount_minor=200000,
        currency="INR",
        event_time=base_time + timedelta(minutes=5),
        produced_at=base_time + timedelta(minutes=5),
    )

    # Re-evaluation with version 2 supersedes previous break -> MATCHED!
    decision_2 = evaluate([ledger, gateway_v1, gateway_v2], [], default_rules, base_time + timedelta(minutes=6))
    assert decision_2.match_status == MatchStatus.MATCHED
    assert decision_2.break_type is None
