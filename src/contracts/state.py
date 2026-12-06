"""
Domain models for operation state, reconciliation decisions, and rule configuration.
"""

from datetime import datetime, timezone
from enum import Enum
from typing import Optional, List, Dict, Any
from pydantic import BaseModel, Field


class MatchStatus(str, Enum):
    MATCHED = "MATCHED"
    MATCHED_FAILED = "MATCHED_FAILED"
    PENDING_COUNTERPART = "PENDING_COUNTERPART"
    PENDING_STATUS = "PENDING_STATUS"
    BREAK = "BREAK"
    BLOCKED_DATA_QUALITY = "BLOCKED_DATA_QUALITY"


class BreakType(str, Enum):
    MISSING_LEDGER = "MISSING_LEDGER"
    MISSING_GATEWAY = "MISSING_GATEWAY"
    STATUS_MISMATCH = "STATUS_MISMATCH"
    STATUS_TIMEOUT = "STATUS_TIMEOUT"
    AMOUNT_MISMATCH = "AMOUNT_MISMATCH"
    CURRENCY_MISMATCH = "CURRENCY_MISMATCH"
    REVERSAL_BREAK = "REVERSAL_BREAK"
    DATA_QUALITY = "DATA_QUALITY"


class RuleConfig(BaseModel):
    """
    Versioned reconciliation rule configuration.
    """
    rules_version: str = Field(default="v2.0", description="Version string identifier for rules")
    rules_hash: str = Field(default="def456hash", description="SHA-256 hash of rule configuration")
    amount_tolerance_minor: int = Field(default=0, ge=0, description="Allowed difference in minor currency units (default 0)")
    pending_sla_seconds: int = Field(default=120, ge=1, description="Default SLA window in seconds for pending counterparts")
    reversal_sla_seconds: int = Field(default=300, ge=1, description="SLA window in seconds for dependent reversals")


class Decision(BaseModel):
    """
    The deterministic output produced by pure evaluation.
    """
    match_status: MatchStatus
    primary_reason: Optional[str] = None
    all_reasons: List[str] = Field(default_factory=list)
    break_type: Optional[BreakType] = None
    pending_since: Optional[datetime] = None
    due_at: Optional[datetime] = None
    input_fingerprint: str
    rules_hash: str


class CanonicalEventRecord(BaseModel):
    """
    Internal model representing an accepted canonical event retrieved from DB.
    """
    canonical_event_id: str
    source_system: str
    event_id: str
    bank_id: str
    channel: str
    txn_ref: str
    operation_id: str
    operation_type: str
    original_operation_id: Optional[str] = None
    source_version: int
    event_type: str
    source_status: str
    canonical_status: str
    amount_minor: int
    currency: str
    event_time: datetime
    produced_at: datetime
