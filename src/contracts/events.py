"""
Pydantic contracts and schemas for source events and boundary validation.
"""

from datetime import datetime, timezone
from enum import Enum
from typing import Optional, List, Dict, Any
from pydantic import BaseModel, Field, field_validator


class SourceSystem(str, Enum):
    LEDGER = "LEDGER"
    GATEWAY = "GATEWAY"


class OperationType(str, Enum):
    PAYMENT = "PAYMENT"
    REVERSAL = "REVERSAL"


class CanonicalStatus(str, Enum):
    PENDING = "PENDING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"


# Canonical status normalization mapping as per spec v2.0
STATUS_MAPPINGS = {
    SourceSystem.GATEWAY: {
        "INITIATED": CanonicalStatus.PENDING,
        "PROCESSING": CanonicalStatus.PENDING,
        "SUCCESS": CanonicalStatus.SUCCEEDED,
        "FAILED": CanonicalStatus.FAILED,
    },
    SourceSystem.LEDGER: {
        "AWAITING_POSTING": CanonicalStatus.PENDING,
        "POSTED": CanonicalStatus.SUCCEEDED,
        "REJECTED_NO_POSTING": CanonicalStatus.FAILED,
    },
}


class SourceEventPayload(BaseModel):
    """
    Validation schema for incoming raw JSON payloads from Kafka streams.
    """
    schema_version: int = Field(default=1, description="Schema version number")
    event_id: str = Field(..., min_length=1, description="Source event identifier")
    source_system: SourceSystem = Field(..., description="LEDGER or GATEWAY")
    bank_id: str = Field(..., min_length=1, description="Bank namespace identity")
    channel: str = Field(..., min_length=1, description="Payment channel (e.g. SIMULATED_UPI)")
    txn_ref: str = Field(..., min_length=1, description="Business transaction reference")
    operation_id: str = Field(default="PAYMENT", description="PAYMENT or linked REVERSAL reference")
    operation_type: OperationType = Field(default=OperationType.PAYMENT, description="Type of operation")
    original_operation_id: Optional[str] = Field(default=None, description="Reference to original payment if reversal")
    source_version: int = Field(default=1, ge=1, description="Monotonically increasing version per source/operation")
    event_type: str = Field(..., description="Event type (e.g. STATE_UPDATE)")
    source_status: str = Field(..., description="Raw status from source system")
    amount_minor: int = Field(..., ge=0, description="Amount in integer minor units (e.g. Paise)")
    currency: str = Field(default="INR", min_length=3, max_length=3, description="ISO 4217 Currency Code")
    event_time: datetime = Field(..., description="Timestamp of event occurrence in UTC")
    produced_at: datetime = Field(..., description="Timestamp of event generation in UTC")

    @field_validator("currency")
    @classmethod
    def validate_currency(cls, v: str) -> str:
        v_upper = v.upper()
        if v_upper not in ("INR", "USD", "EUR"):
            raise ValueError(f"Unsupported currency: {v}")
        return v_upper

    @field_validator("event_time", "produced_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v.astimezone(timezone.utc)


def normalize_status(source_system: SourceSystem, raw_status: str) -> CanonicalStatus:
    """
    Normalizes a raw source system status string to a canonical status.
    Raises ValueError for unrecognized or unmapped status strings.
    """
    system_mappings = STATUS_MAPPINGS.get(source_system, {})
    if raw_status in system_mappings:
        return system_mappings[raw_status]
    raise ValueError(f"Unrecognized status '{raw_status}' for source system {source_system}")
