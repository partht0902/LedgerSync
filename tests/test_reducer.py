"""
Unit test suite for pure reducer engine (Gate 1).
Validates state reduction, version precedence, SLA deadline handling, and match status logic.
"""

from datetime import datetime, timedelta, timezone
import pytest

from src.contracts.events import SourceSystem, CanonicalStatus
from src.contracts.state import (
    CanonicalEventRecord,
    MatchStatus,
    BreakType,
    RuleConfig,
)
from src.engine.reducer import evaluate, compute_input_fingerprint


@pytest.fixture
def default_rules():
    return RuleConfig(rules_version="v2.0", rules_hash="test_hash_123", pending_sla_seconds=120)


@pytest.fixture
def base_time():
    return datetime(2026, 9, 6, 10, 0, 0, tzinfo=timezone.utc)


def create_event(
    canonical_event_id: str,
    source_system: str,
    event_id: str,
    source_version: int,
    canonical_status: str,
    amount_minor: int = 100000,
    currency: str = "INR",
    event_time: datetime = None,
    operation_type: str = "PAYMENT",
) -> CanonicalEventRecord:
    if event_time is None:
        event_time = datetime(2026, 9, 6, 10, 0, 0, tzinfo=timezone.utc)
    return CanonicalEventRecord(
        canonical_event_id=canonical_event_id,
        source_system=source_system,
        event_id=event_id,
        bank_id="DEMO_BANK",
        channel="SIMULATED_UPI",
        txn_ref="TXN-001",
        operation_id="PAYMENT",
        operation_type=operation_type,
        source_version=source_version,
        event_type="STATE_UPDATE",
        source_status=canonical_status,
        canonical_status=canonical_status,
        amount_minor=amount_minor,
        currency=currency,
        event_time=event_time,
        produced_at=event_time,
    )


def test_exact_matched_payment(default_rules, base_time):
    ledger = create_event("c1", SourceSystem.LEDGER.value, "e1", 1, CanonicalStatus.SUCCEEDED.value, 100000, "INR", base_time)
    gateway = create_event("c2", SourceSystem.GATEWAY.value, "e2", 1, CanonicalStatus.SUCCEEDED.value, 100000, "INR", base_time + timedelta(seconds=5))

    decision = evaluate([ledger, gateway], [], default_rules, base_time + timedelta(seconds=10))

    assert decision.match_status == MatchStatus.MATCHED
    assert decision.primary_reason == "Both systems reported SUCCEEDED with equal amount and currency"
    assert decision.break_type is None


def test_exact_matched_failed_payment(default_rules, base_time):
    ledger = create_event("c1", SourceSystem.LEDGER.value, "e1", 1, CanonicalStatus.FAILED.value, 100000, "INR", base_time)
    gateway = create_event("c2", SourceSystem.GATEWAY.value, "e2", 1, CanonicalStatus.FAILED.value, 100000, "INR", base_time + timedelta(seconds=5))

    decision = evaluate([ledger, gateway], [], default_rules, base_time + timedelta(seconds=10))

    assert decision.match_status == MatchStatus.MATCHED_FAILED
    assert decision.break_type is None


def test_amount_mismatch_break(default_rules, base_time):
    ledger = create_event("c1", SourceSystem.LEDGER.value, "e1", 1, CanonicalStatus.SUCCEEDED.value, 100000, "INR", base_time)
    gateway = create_event("c2", SourceSystem.GATEWAY.value, "e2", 1, CanonicalStatus.SUCCEEDED.value, 125000, "INR", base_time)

    decision = evaluate([ledger, gateway], [], default_rules, base_time + timedelta(seconds=10))

    assert decision.match_status == MatchStatus.BREAK
    assert decision.break_type == BreakType.AMOUNT_MISMATCH
    assert "Amount mismatch" in decision.primary_reason


def test_status_mismatch_break(default_rules, base_time):
    ledger = create_event("c1", SourceSystem.LEDGER.value, "e1", 1, CanonicalStatus.SUCCEEDED.value, 100000, "INR", base_time)
    gateway = create_event("c2", SourceSystem.GATEWAY.value, "e2", 1, CanonicalStatus.FAILED.value, 100000, "INR", base_time)

    decision = evaluate([ledger, gateway], [], default_rules, base_time + timedelta(seconds=10))

    assert decision.match_status == MatchStatus.BREAK
    assert decision.break_type == BreakType.STATUS_MISMATCH
    assert "Status mismatch" in decision.primary_reason


def test_currency_mismatch_break(default_rules, base_time):
    ledger = create_event("c1", SourceSystem.LEDGER.value, "e1", 1, CanonicalStatus.SUCCEEDED.value, 100000, "INR", base_time)
    gateway = create_event("c2", SourceSystem.GATEWAY.value, "e2", 1, CanonicalStatus.SUCCEEDED.value, 100000, "USD", base_time)

    decision = evaluate([ledger, gateway], [], default_rules, base_time + timedelta(seconds=10))

    assert decision.match_status == MatchStatus.BREAK
    assert decision.break_type == BreakType.CURRENCY_MISMATCH


def test_pending_counterpart_before_deadline(default_rules, base_time):
    ledger = create_event("c1", SourceSystem.LEDGER.value, "e1", 1, CanonicalStatus.SUCCEEDED.value, 100000, "INR", base_time)

    # Evaluation time at 30 seconds (SLA is 120s)
    eval_time = base_time + timedelta(seconds=30)
    decision = evaluate([ledger], [], default_rules, eval_time)

    assert decision.match_status == MatchStatus.PENDING_COUNTERPART
    assert decision.due_at == base_time + timedelta(seconds=120)


def test_missing_counterpart_break_after_deadline(default_rules, base_time):
    ledger = create_event("c1", SourceSystem.LEDGER.value, "e1", 1, CanonicalStatus.SUCCEEDED.value, 100000, "INR", base_time)

    # Evaluation time at 150 seconds (past 120s SLA)
    eval_time = base_time + timedelta(seconds=150)
    decision = evaluate([ledger], [], default_rules, eval_time)

    assert decision.match_status == MatchStatus.BREAK
    assert decision.break_type == BreakType.MISSING_GATEWAY


def test_higher_source_version_supersedes(default_rules, base_time):
    ledger_v1 = create_event("c1", SourceSystem.LEDGER.value, "e1", 1, CanonicalStatus.PENDING.value, 100000, "INR", base_time)
    ledger_v2 = create_event("c2", SourceSystem.LEDGER.value, "e2", 2, CanonicalStatus.SUCCEEDED.value, 100000, "INR", base_time + timedelta(seconds=10))
    gateway_v1 = create_event("c3", SourceSystem.GATEWAY.value, "e3", 1, CanonicalStatus.SUCCEEDED.value, 100000, "INR", base_time + timedelta(seconds=5))

    decision = evaluate([ledger_v1, ledger_v2, gateway_v1], [], default_rules, base_time + timedelta(seconds=20))

    assert decision.match_status == MatchStatus.MATCHED
    assert decision.break_type is None


def test_identity_conflict_blocks_dq(default_rules, base_time):
    ledger = create_event("c1", SourceSystem.LEDGER.value, "e1", 1, CanonicalStatus.SUCCEEDED.value, 100000, "INR", base_time)
    conflicts = [{"event_id": "e1", "reason": "Reuse of event_id with conflicting payload"}]

    decision = evaluate([ledger], conflicts, default_rules, base_time)

    assert decision.match_status == MatchStatus.BLOCKED_DATA_QUALITY
    assert decision.break_type == BreakType.DATA_QUALITY
