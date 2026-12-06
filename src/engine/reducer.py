"""
Pure state reduction and reconciliation matching engine.
Contains zero database or side-effect code.
"""

import hashlib
import json
from datetime import datetime, timedelta, timezone
from typing import List, Dict, Any, Optional, Tuple

from src.contracts.events import SourceSystem, CanonicalStatus
from src.contracts.state import (
    CanonicalEventRecord,
    Decision,
    MatchStatus,
    BreakType,
    RuleConfig,
)


def compute_input_fingerprint(
    accepted_events: List[CanonicalEventRecord],
    validation_conflicts: List[Dict[str, Any]],
    rules_hash: str,
) -> str:
    """
    Computes a deterministic SHA-256 fingerprint for the input dataset and rule version.
    """
    event_signatures = [
        f"{e.source_system}:{e.event_id}:{e.source_version}:{e.canonical_status}:{e.amount_minor}:{e.currency}"
        for e in sorted(accepted_events, key=lambda x: (x.source_system, x.source_version, x.event_id))
    ]
    conflict_signatures = [
        f"{c.get('source_system')}:{c.get('event_id')}:{c.get('reason')}"
        for c in sorted(validation_conflicts, key=lambda x: x.get("event_id", ""))
    ]
    raw_str = "|".join(event_signatures) + "||" + "|".join(conflict_signatures) + "||" + rules_hash
    return hashlib.sha256(raw_str.encode("utf-8")).hexdigest()


def evaluate(
    accepted_events: List[CanonicalEventRecord],
    validation_conflicts: List[Dict[str, Any]],
    rule_config: RuleConfig,
    evaluation_time: datetime,
) -> Decision:
    """
    Pure evaluation function:
    (accepted_events, validation_conflicts, rule_config, evaluation_time) -> Decision
    """
    if evaluation_time.tzinfo is None:
        evaluation_time = evaluation_time.replace(tzinfo=timezone.utc)
    else:
        evaluation_time = evaluation_time.astimezone(timezone.utc)

    input_fp = compute_input_fingerprint(accepted_events, validation_conflicts, rule_config.rules_hash)

    # 1. Data Quality / Identity Conflict Check
    if validation_conflicts:
        return Decision(
            match_status=MatchStatus.BLOCKED_DATA_QUALITY,
            primary_reason=f"Identity/Validation conflict: {validation_conflicts[0].get('reason', 'Unadjudicated conflict')}",
            all_reasons=[c.get("reason", "Conflict") for c in validation_conflicts],
            break_type=BreakType.DATA_QUALITY,
            input_fingerprint=input_fp,
            rules_hash=rule_config.rules_hash,
        )

    if not accepted_events:
        return Decision(
            match_status=MatchStatus.PENDING_COUNTERPART,
            primary_reason="No source events received yet",
            all_reasons=["No evidence present"],
            input_fingerprint=input_fp,
            rules_hash=rule_config.rules_hash,
        )

    # 2. Select Highest Source Versions per Source System
    ledger_events = [e for e in accepted_events if e.source_system == SourceSystem.LEDGER.value]
    gateway_events = [e for e in accepted_events if e.source_system == SourceSystem.GATEWAY.value]

    active_ledger: Optional[CanonicalEventRecord] = (
        max(ledger_events, key=lambda x: x.source_version) if ledger_events else None
    )
    active_gateway: Optional[CanonicalEventRecord] = (
        max(gateway_events, key=lambda x: x.source_version) if gateway_events else None
    )

    all_event_times = [e.event_time for e in accepted_events]
    first_seen_at = min(all_event_times)
    
    sla_seconds = rule_config.pending_sla_seconds
    # If operation is a reversal, use reversal SLA window
    if any(e.operation_type == "REVERSAL" for e in accepted_events):
        sla_seconds = rule_config.reversal_sla_seconds
        
    due_at = first_seen_at + timedelta(seconds=sla_seconds)

    # 3. Missing Counterpart Cases
    if active_ledger is None and active_gateway is not None:
        if evaluation_time < due_at:
            return Decision(
                match_status=MatchStatus.PENDING_COUNTERPART,
                primary_reason="Gateway event received; waiting for Ledger posting counterpart",
                all_reasons=["Missing Ledger counterpart"],
                pending_since=first_seen_at,
                due_at=due_at,
                input_fingerprint=input_fp,
                rules_hash=rule_config.rules_hash,
            )
        else:
            return Decision(
                match_status=MatchStatus.BREAK,
                primary_reason="Missing Ledger counterpart past SLA window",
                all_reasons=["Missing Ledger counterpart past SLA"],
                break_type=BreakType.MISSING_LEDGER,
                pending_since=first_seen_at,
                due_at=due_at,
                input_fingerprint=input_fp,
                rules_hash=rule_config.rules_hash,
            )

    if active_gateway is None and active_ledger is not None:
        if evaluation_time < due_at:
            return Decision(
                match_status=MatchStatus.PENDING_COUNTERPART,
                primary_reason="Ledger posting received; waiting for Gateway callback counterpart",
                all_reasons=["Missing Gateway counterpart"],
                pending_since=first_seen_at,
                due_at=due_at,
                input_fingerprint=input_fp,
                rules_hash=rule_config.rules_hash,
            )
        else:
            return Decision(
                match_status=MatchStatus.BREAK,
                primary_reason="Missing Gateway counterpart past SLA window",
                all_reasons=["Missing Gateway counterpart past SLA"],
                break_type=BreakType.MISSING_GATEWAY,
                pending_since=first_seen_at,
                due_at=due_at,
                input_fingerprint=input_fp,
                rules_hash=rule_config.rules_hash,
            )

    # 4. Both Sides Present: Perform Comparative Validation
    # Type narrowing for mypy/ide: active_ledger & active_gateway are non-None here
    assert active_ledger is not None and active_gateway is not None

    reasons: List[str] = []
    primary_break_type: Optional[BreakType] = None

    # Currency Check
    if active_ledger.currency != active_gateway.currency:
        reasons.append(f"Currency mismatch: Ledger={active_ledger.currency}, Gateway={active_gateway.currency}")
        if primary_break_type is None:
            primary_break_type = BreakType.CURRENCY_MISMATCH

    # Amount Check
    diff_minor = abs(active_ledger.amount_minor - active_gateway.amount_minor)
    if diff_minor > rule_config.amount_tolerance_minor:
        reasons.append(
            f"Amount mismatch: Ledger={active_ledger.amount_minor}, Gateway={active_gateway.amount_minor} (Diff={diff_minor})"
        )
        if primary_break_type is None:
            primary_break_type = BreakType.AMOUNT_MISMATCH

    # Status Check
    ledger_pending = active_ledger.canonical_status == CanonicalStatus.PENDING.value
    gateway_pending = active_gateway.canonical_status == CanonicalStatus.PENDING.value

    if ledger_pending or gateway_pending:
        if evaluation_time < due_at:
            return Decision(
                match_status=MatchStatus.PENDING_STATUS,
                primary_reason="One or both source events remain in non-terminal PENDING state",
                all_reasons=["Pending non-terminal status"],
                pending_since=first_seen_at,
                due_at=due_at,
                input_fingerprint=input_fp,
                rules_hash=rule_config.rules_hash,
            )
        else:
            reasons.append("Source event stayed in non-terminal PENDING status past SLA deadline")
            if primary_break_type is None:
                primary_break_type = BreakType.STATUS_TIMEOUT

    elif active_ledger.canonical_status != active_gateway.canonical_status:
        reasons.append(
            f"Status mismatch: Ledger={active_ledger.canonical_status}, Gateway={active_gateway.canonical_status}"
        )
        if primary_break_type is None:
            primary_break_type = BreakType.STATUS_MISMATCH

    # Evaluate Result based on reasons
    if reasons:
        primary_reason = reasons[0]
        return Decision(
            match_status=MatchStatus.BREAK,
            primary_reason=primary_reason,
            all_reasons=reasons,
            break_type=primary_break_type,
            pending_since=first_seen_at,
            due_at=due_at,
            input_fingerprint=input_fp,
            rules_hash=rule_config.rules_hash,
        )

    # 5. Perfect Match Evaluation
    if (
        active_ledger.canonical_status == CanonicalStatus.SUCCEEDED.value
        and active_gateway.canonical_status == CanonicalStatus.SUCCEEDED.value
    ):
        return Decision(
            match_status=MatchStatus.MATCHED,
            primary_reason="Both systems reported SUCCEEDED with equal amount and currency",
            all_reasons=[],
            pending_since=first_seen_at,
            due_at=due_at,
            input_fingerprint=input_fp,
            rules_hash=rule_config.rules_hash,
        )

    if (
        active_ledger.canonical_status == CanonicalStatus.FAILED.value
        and active_gateway.canonical_status == CanonicalStatus.FAILED.value
    ):
        return Decision(
            match_status=MatchStatus.MATCHED_FAILED,
            primary_reason="Both systems reported FAILED with equal amount and currency",
            all_reasons=[],
            pending_since=first_seen_at,
            due_at=due_at,
            input_fingerprint=input_fp,
            rules_hash=rule_config.rules_hash,
        )

    # Fallback default (unreachable under normal status enum values)
    return Decision(
        match_status=MatchStatus.BREAK,
        primary_reason="Unmapped status combination",
        all_reasons=["Unknown status pattern"],
        break_type=BreakType.STATUS_MISMATCH,
        pending_since=first_seen_at,
        due_at=due_at,
        input_fingerprint=input_fp,
        rules_hash=rule_config.rules_hash,
    )
