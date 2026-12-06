"""
Data Access Object (DAO) and Repository for LedgerSync database tables.
Supports PostgreSQL and SQLite transactional operations, locking, and multi-database compatibility.
"""

import hashlib
import json
import os
import uuid
from datetime import datetime, timedelta, timezone
from typing import List, Dict, Any, Optional, Tuple, Union

from src.contracts.events import SourceEventPayload, normalize_status
from src.contracts.state import CanonicalEventRecord, Decision, MatchStatus, BreakType


def is_sqlite(conn: Any) -> bool:
    """Helper to detect if connection wrapper or raw conn is SQLite."""
    return type(conn).__name__.startswith("SQLite") or type(conn).__module__.startswith("sqlite3")


def init_db(conn: Any, schema_path: Optional[str] = None):
    """
    Executes the DDL schema to initialize PostgreSQL or SQLite database tables.
    """
    base_dir = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    if schema_path is None:
        if is_sqlite(conn):
            schema_path = os.path.join(base_dir, "sql", "schema_sqlite.sql")
        else:
            schema_path = os.path.join(base_dir, "sql", "schema.sql")

    with open(schema_path, "r", encoding="utf-8") as f:
        sql = f.read()

    with conn.cursor() as cur:
        # SQLite executescript style if multiple statements
        if is_sqlite(conn):
            for statement in sql.split(";"):
                stmt = statement.strip()
                if stmt:
                    cur.execute(stmt)
        else:
            cur.execute(sql)
    conn.commit()


def reset_test_database_safely(conn: Any):
    """
    Safely resets database tables ONLY IF BOTH conditions are met:
    1. The connected database is explicitly a disposable test database (name ends with '_test').
    2. The environment flag ALLOW_TEST_DB_RESET=true is set.
    Fails closed if either condition is missing, ensuring the application database 'ledgersync' is NEVER reset.
    """
    allow_flag = os.getenv("ALLOW_TEST_DB_RESET", "").lower() == "true"

    if is_sqlite(conn):
        is_test_db = "test" in str(getattr(conn, "database", "")).lower()
        if not (is_test_db and allow_flag):
            raise RuntimeError(
                "SAFETY CHECK FAILED: Refusing to reset SQLite database! "
                "Target database must be a test file AND ALLOW_TEST_DB_RESET=true must be set."
            )
        with conn.cursor() as cur:
            cur.execute("DELETE FROM raw_delivery;")
            cur.execute("DELETE FROM processing_work;")
            cur.execute("DELETE FROM canonical_event;")
            cur.execute("DELETE FROM event_alias;")
            cur.execute("DELETE FROM event_conflict;")
            cur.execute("DELETE FROM quarantine;")
            cur.execute("DELETE FROM operation_state;")
            cur.execute("DELETE FROM reconciliation_revision;")
            cur.execute("DELETE FROM exception_case;")
            cur.execute("DELETE FROM exception_audit;")
            cur.execute("DELETE FROM export_outbox;")
            cur.execute("DELETE FROM export_manifest;")
            cur.execute("DELETE FROM reconciliation_run;")
            cur.execute("DELETE FROM report_result;")
        conn.commit()
    else:
        with conn.cursor() as cur:
            cur.execute("SELECT current_database();")
            row = cur.fetchone()
            current_db = row[0] if isinstance(row, (tuple, list)) else (row["current_database"] if row else "")
            is_test_db = current_db.endswith("_test")

            if not (is_test_db and allow_flag):
                raise RuntimeError(
                    f"SAFETY CHECK FAILED: Refusing to reset database '{current_db}'! "
                    "Target database must explicitly end with '_test' (e.g. ledgersync_test) AND ALLOW_TEST_DB_RESET=true must be set."
                )
            cur.execute(
                "TRUNCATE raw_delivery, processing_work, canonical_event, event_alias, event_conflict, quarantine, "
                "operation_state, reconciliation_revision, exception_case, exception_audit, export_outbox, "
                "export_manifest, reconciliation_run, report_result CASCADE;"
            )
        conn.commit()




def compute_payload_hash(payload_bytes: bytes) -> str:
    return hashlib.sha256(payload_bytes).hexdigest()


def build_operation_key(bank_id: str, channel: str, txn_ref: str, operation_id: str) -> str:
    return f"{bank_id}:{channel}:{txn_ref}:{operation_id}"


def insert_raw_delivery(
    conn: Any,
    source_cluster_id: str,
    topic: str,
    partition: int,
    offset: int,
    kafka_timestamp: Union[datetime, str],
    payload_bytes: bytes,
) -> Optional[str]:
    """
    Atomically inserts a raw delivery record and creates a processing work item.
    Returns delivery_id if newly inserted, None if duplicate.
    """
    payload_hash = compute_payload_hash(payload_bytes)
    delivery_id = str(uuid.uuid4())
    work_id = str(uuid.uuid4())
    ts_str = kafka_timestamp.isoformat() if isinstance(kafka_timestamp, datetime) else str(kafka_timestamp)

    with conn.cursor() as cur:
        if is_sqlite(conn):
            cur.execute(
                """
                INSERT INTO raw_delivery (
                    delivery_id, source_cluster_id, topic, partition, "offset", kafka_timestamp, payload_bytes, payload_hash, disposition
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'PENDING')
                ON CONFLICT (source_cluster_id, topic, partition, "offset") DO NOTHING;
                """,
                (delivery_id, source_cluster_id, topic, partition, offset, ts_str, payload_bytes, payload_hash),
            )
            if cur.rowcount == 0:
                return None
            
            cur.execute(
                """
                INSERT INTO processing_work (work_id, delivery_id, status)
                VALUES (%s, %s, 'PENDING')
                ON CONFLICT (delivery_id) DO NOTHING;
                """,
                (work_id, delivery_id),
            )
            return delivery_id
        else:
            cur.execute(
                """
                INSERT INTO raw_delivery (
                    source_cluster_id, topic, partition, "offset", kafka_timestamp, payload_bytes, payload_hash, disposition
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, 'PENDING')
                ON CONFLICT (source_cluster_id, topic, partition, "offset") DO NOTHING
                RETURNING delivery_id;
                """,
                (source_cluster_id, topic, partition, offset, kafka_timestamp, payload_bytes, payload_hash),
            )
            row = cur.fetchone()
            if not row:
                return None
            actual_delivery_id = str(row["delivery_id"])
            cur.execute(
                """
                INSERT INTO processing_work (delivery_id, status)
                VALUES (%s, 'PENDING')
                ON CONFLICT (delivery_id) DO NOTHING;
                """,
                (actual_delivery_id,),
            )
            return actual_delivery_id


def claim_pending_work(conn: Any, worker_id: str, limit: int = 1) -> List[Dict[str, Any]]:
    """
    Claims pending work items using FOR UPDATE SKIP LOCKED.
    """
    with conn.cursor() as cur:
        if is_sqlite(conn):
            cur.execute(
                """
                SELECT w.work_id, w.delivery_id, r.topic, r.partition, r."offset", r.payload_bytes, r.received_at
                FROM processing_work w
                JOIN raw_delivery r ON w.delivery_id = r.delivery_id
                WHERE w.status = 'PENDING'
                ORDER BY w.created_at ASC
                LIMIT %s;
                """,
                (limit,),
            )
        else:
            cur.execute(
                """
                SELECT w.work_id, w.delivery_id, r.topic, r.partition, r."offset", r.payload_bytes, r.received_at
                FROM processing_work w
                JOIN raw_delivery r ON w.delivery_id = r.delivery_id
                WHERE w.status = 'PENDING'
                ORDER BY w.created_at ASC
                LIMIT %s
                FOR UPDATE OF w SKIP LOCKED;
                """,
                (limit,),
            )
        rows = cur.fetchall()
        claimed = []
        for r in rows:
            w_id = str(r["work_id"])
            if is_sqlite(conn):
                cur.execute(
                    """
                    UPDATE processing_work
                    SET status = 'IN_PROGRESS', locked_by = %s, locked_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
                    WHERE work_id = %s;
                    """,
                    (worker_id, w_id),
                )
            else:
                cur.execute(
                    """
                    UPDATE processing_work
                    SET status = 'IN_PROGRESS', locked_by = %s, locked_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
                    WHERE work_id = %s::uuid;
                    """,
                    (worker_id, w_id),
                )
            claimed.append(dict(r))
        return claimed


def ensure_operation_state(
    conn: Any,
    bank_id: str,
    channel: str,
    txn_ref: str,
    operation_id: str,
    operation_type: str,
    original_operation_id: Optional[str],
    first_seen_at: datetime,
    pending_sla_seconds: int = 120,
) -> str:
    """
    Inserts a placeholder operation_state row if it does not yet exist.
    Returns the operation_key.
    """
    op_key = build_operation_key(bank_id, channel, txn_ref, operation_id)
    due_at = first_seen_at + timedelta(seconds=pending_sla_seconds)
    first_seen_str = first_seen_at.isoformat()
    due_at_str = due_at.isoformat()

    with conn.cursor() as cur:
        if is_sqlite(conn):
            cur.execute(
                """
                INSERT INTO operation_state (
                    operation_key, bank_id, channel, txn_ref, operation_id, operation_type,
                    original_operation_id, match_status, first_seen_at, pending_since, due_at,
                    current_revision, rules_hash
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, 'PENDING_COUNTERPART', %s, %s, %s, 1, 'v2.0_default')
                ON CONFLICT (operation_key) DO NOTHING;
                """,
                (
                    op_key, bank_id, channel, txn_ref, operation_id, operation_type,
                    original_operation_id, first_seen_str, first_seen_str, due_at_str,
                ),
            )
        else:
            cur.execute(
                """
                INSERT INTO operation_state (
                    operation_key, bank_id, channel, txn_ref, operation_id, operation_type,
                    original_operation_id, match_status, first_seen_at, pending_since, due_at,
                    current_revision, rules_hash
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, 'PENDING_COUNTERPART', %s, %s, %s, 1, 'v2.0_default')
                ON CONFLICT (operation_key) DO NOTHING;
                """,
                (
                    op_key, bank_id, channel, txn_ref, operation_id, operation_type,
                    original_operation_id, first_seen_at, first_seen_at, due_at,
                ),
            )

        # Atomically persist initial reconciliation decision (Revision 1) in reconciliation_revision
        rev_id = str(uuid.uuid4())
        init_reason = "Initial event received; awaiting counterpart event within SLA window"
        input_fp = hashlib.sha256(f"{op_key}:PENDING_COUNTERPART:{first_seen_str}:v2.0_default".encode("utf-8")).hexdigest()

        if is_sqlite(conn):
            cur.execute(
                """
                INSERT INTO reconciliation_revision (
                    revision_id, operation_key, revision_number, match_status, primary_reason, all_reasons,
                    input_fingerprint, rules_hash
                ) VALUES (%s, %s, 1, 'PENDING_COUNTERPART', %s, %s, %s, 'v2.0_default')
                ON CONFLICT (operation_key, revision_number) DO NOTHING;
                """,
                (rev_id, op_key, init_reason, json.dumps([init_reason]), input_fp),
            )
        else:
            cur.execute(
                """
                INSERT INTO reconciliation_revision (
                    revision_id, operation_key, revision_number, match_status, primary_reason, all_reasons,
                    input_fingerprint, rules_hash
                ) VALUES (%s::uuid, %s, 1, 'PENDING_COUNTERPART', %s, %s, %s, 'v2.0_default')
                ON CONFLICT (operation_key, revision_number) DO NOTHING;
                """,
                (rev_id, op_key, init_reason, [init_reason], input_fp),
            )

    return op_key


def lock_operation_state(conn: Any, operation_key: str) -> Optional[Dict[str, Any]]:
    """
    Acquires an exclusive row lock on operation_state.
    """
    with conn.cursor() as cur:
        if is_sqlite(conn):
            cur.execute("SELECT * FROM operation_state WHERE operation_key = %s;", (operation_key,))
        else:
            cur.execute("SELECT * FROM operation_state WHERE operation_key = %s FOR UPDATE;", (operation_key,))
        return cur.fetchone()


def record_canonical_event_or_conflict(
    conn: Any,
    delivery_id: str,
    event: SourceEventPayload,
) -> Tuple[Optional[str], Optional[str]]:
    """
    Records an incoming parsed event.
    Returns (canonical_event_id, conflict_id/alias_id).
    Handles exact event duplicate -> event_alias, conflict -> event_conflict.
    """
    canonical_status = normalize_status(event.source_system, event.source_status).value
    event_time_str = event.event_time.isoformat()
    produced_at_str = event.produced_at.isoformat()

    with conn.cursor() as cur:
        # Check if event_id already exists for this source system
        cur.execute(
            """
            SELECT canonical_event_id, source_version, amount_minor, currency, canonical_status
            FROM canonical_event
            WHERE source_system = %s AND event_id = %s;
            """,
            (event.source_system.value, event.event_id),
        )
        existing = cur.fetchone()

        if existing:
            is_identical = (
                existing["source_version"] == event.source_version
                and existing["amount_minor"] == event.amount_minor
                and existing["currency"] == event.currency
                and existing["canonical_status"] == canonical_status
            )
            if is_identical:
                alias_id = str(uuid.uuid4())
                cur.execute(
                    """
                    INSERT INTO event_alias (alias_id, canonical_event_id, new_event_id, new_delivery_id)
                    VALUES (%s, %s, %s, %s)
                    ON CONFLICT DO NOTHING;
                    """,
                    (alias_id, existing["canonical_event_id"], event.event_id, delivery_id),
                )
                return str(existing["canonical_event_id"]), alias_id
            else:
                conflict_id = str(uuid.uuid4())
                cur.execute(
                    """
                    INSERT INTO event_conflict (conflict_id, source_system, event_id, existing_canonical_id, conflicting_delivery_id, reason)
                    VALUES (%s, %s, %s, %s, %s, %s);
                    """,
                    (
                        conflict_id,
                        event.source_system.value,
                        event.event_id,
                        existing["canonical_event_id"],
                        delivery_id,
                        "Conflicting payload content for duplicate event_id",
                    ),
                )
                return None, conflict_id

        # Clean new canonical event
        canonical_event_id = str(uuid.uuid4())
        cur.execute(
            """
            INSERT INTO canonical_event (
                canonical_event_id, delivery_id, source_system, event_id, bank_id, channel, txn_ref,
                operation_id, operation_type, original_operation_id, source_version,
                event_type, source_status, canonical_status, amount_minor, currency,
                event_time, produced_at
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
            """,
            (
                canonical_event_id,
                delivery_id,
                event.source_system.value,
                event.event_id,
                event.bank_id,
                event.channel,
                event.txn_ref,
                event.operation_id,
                event.operation_type.value,
                event.original_operation_id,
                event.source_version,
                event.event_type,
                event.source_status,
                canonical_status,
                event.amount_minor,
                event.currency,
                event_time_str if is_sqlite(conn) else event.event_time,
                produced_at_str if is_sqlite(conn) else event.produced_at,
            ),
        )
        return canonical_event_id, None


def get_accepted_events_for_operation(conn: Any, bank_id: str, channel: str, txn_ref: str, operation_id: str) -> List[CanonicalEventRecord]:
    """
    Fetches all accepted canonical events for the operation key.
    """
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT canonical_event_id, source_system, event_id, bank_id, channel, txn_ref,
                   operation_id, operation_type, original_operation_id, source_version,
                   event_type, source_status, canonical_status, amount_minor, currency,
                   event_time, produced_at
            FROM canonical_event
            WHERE bank_id = %s AND channel = %s AND txn_ref = %s AND operation_id = %s
            ORDER BY source_version ASC;
            """,
            (bank_id, channel, txn_ref, operation_id),
        )
        rows = cur.fetchall()
        records = []
        for r in rows:
            d = dict(r)
            d["canonical_event_id"] = str(d["canonical_event_id"])
            if isinstance(d["event_time"], str):
                d["event_time"] = datetime.fromisoformat(d["event_time"])
            if isinstance(d["produced_at"], str):
                d["produced_at"] = datetime.fromisoformat(d["produced_at"])
            records.append(CanonicalEventRecord(**d))
        return records


def get_validation_conflicts_for_operation(conn: Any, bank_id: str, channel: str, txn_ref: str, operation_id: str) -> List[Dict[str, Any]]:
    """
    Fetches unadjudicated conflicts associated with the operation key.
    """
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT c.*
            FROM event_conflict c
            WHERE c.status = 'UNADJUDICATED';
            """,
        )
        return [dict(r) for r in cur.fetchall()]


def apply_reconciliation_decision(
    conn: Any,
    operation_key: str,
    decision: Decision,
    accepted_events: List[CanonicalEventRecord],
    work_id: Optional[str] = None,
) -> int:
    """
    Applies the decision to operation_state, appends reconciliation_revision,
    manages exception_case, inserts export_outbox, and completes processing_work.
    Returns the new revision_number.
    """
    ledger_events = [e for e in accepted_events if e.source_system == "LEDGER"]
    gateway_events = [e for e in accepted_events if e.source_system == "GATEWAY"]

    active_ledger = max(ledger_events, key=lambda x: x.source_version) if ledger_events else None
    active_gateway = max(gateway_events, key=lambda x: x.source_version) if gateway_events else None

    ledger_id = active_ledger.canonical_event_id if active_ledger else None
    gateway_id = active_gateway.canonical_event_id if active_gateway else None
    ledger_ver = active_ledger.source_version if active_ledger else None
    gateway_ver = active_gateway.source_version if active_gateway else None

    amount = active_ledger.amount_minor if active_ledger else (active_gateway.amount_minor if active_gateway else None)
    currency = active_ledger.currency if active_ledger else (active_gateway.currency if active_gateway else None)

    reasons_json = json.dumps(decision.all_reasons)
    pending_since_val = decision.pending_since.isoformat() if decision.pending_since else None
    due_at_val = decision.due_at.isoformat() if decision.due_at else None

    with conn.cursor() as cur:
        # Get current state
        if is_sqlite(conn):
            cur.execute("SELECT current_revision, match_status FROM operation_state WHERE operation_key = %s;", (operation_key,))
        else:
            cur.execute("SELECT current_revision, match_status FROM operation_state WHERE operation_key = %s FOR UPDATE;", (operation_key,))
        curr = cur.fetchone()
        prev_revision = curr["current_revision"] if curr else 0
        if curr and curr["match_status"] == decision.match_status.value and prev_revision == 1:
            new_revision = 1
        else:
            new_revision = prev_revision + 1

        # Update operation_state
        if is_sqlite(conn):
            cur.execute(
                """
                UPDATE operation_state
                SET selected_ledger_event_id = %s,
                    selected_ledger_version = %s,
                    selected_gateway_event_id = %s,
                    selected_gateway_version = %s,
                    match_status = %s,
                    primary_reason = %s,
                    all_reasons = %s,
                    amount_minor = %s,
                    currency = %s,
                    pending_since = COALESCE(%s, pending_since),
                    due_at = COALESCE(%s, due_at),
                    current_revision = %s,
                    rules_hash = %s,
                    updated_at = CURRENT_TIMESTAMP
                WHERE operation_key = %s;
                """,
                (
                    ledger_id, ledger_ver, gateway_id, gateway_ver,
                    decision.match_status.value, decision.primary_reason,
                    reasons_json, amount, currency,
                    pending_since_val, due_at_val,
                    new_revision, decision.rules_hash, operation_key,
                ),
            )
        else:
            cur.execute(
                """
                UPDATE operation_state
                SET selected_ledger_event_id = %s::uuid,
                    selected_ledger_version = %s,
                    selected_gateway_event_id = %s::uuid,
                    selected_gateway_version = %s,
                    match_status = %s,
                    primary_reason = %s,
                    all_reasons = %s,
                    amount_minor = %s,
                    currency = %s,
                    pending_since = COALESCE(%s, pending_since),
                    due_at = COALESCE(%s, due_at),
                    current_revision = %s,
                    rules_hash = %s,
                    updated_at = CURRENT_TIMESTAMP
                WHERE operation_key = %s;
                """,
                (
                    ledger_id, ledger_ver, gateway_id, gateway_ver,
                    decision.match_status.value, decision.primary_reason,
                    decision.all_reasons, amount, currency,
                    decision.pending_since, decision.due_at,
                    new_revision, decision.rules_hash, operation_key,
                ),
            )

        # Append or enrich reconciliation_revision
        revision_id = str(uuid.uuid4())
        if is_sqlite(conn):
            cur.execute(
                """
                INSERT INTO reconciliation_revision (
                    revision_id, operation_key, revision_number, match_status, primary_reason, all_reasons,
                    ledger_event_id, gateway_event_id, ledger_version, gateway_version,
                    input_fingerprint, rules_hash
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (operation_key, revision_number) DO UPDATE SET
                    ledger_event_id = COALESCE(EXCLUDED.ledger_event_id, reconciliation_revision.ledger_event_id),
                    gateway_event_id = COALESCE(EXCLUDED.gateway_event_id, reconciliation_revision.gateway_event_id),
                    ledger_version = COALESCE(EXCLUDED.ledger_version, reconciliation_revision.ledger_version),
                    gateway_version = COALESCE(EXCLUDED.gateway_version, reconciliation_revision.gateway_version),
                    input_fingerprint = EXCLUDED.input_fingerprint;
                """,
                (
                    revision_id, operation_key, new_revision, decision.match_status.value, decision.primary_reason,
                    reasons_json, ledger_id, gateway_id, ledger_ver, gateway_ver, decision.input_fingerprint, decision.rules_hash,
                ),
            )
        else:
            cur.execute(
                """
                INSERT INTO reconciliation_revision (
                    revision_id, operation_key, revision_number, match_status, primary_reason, all_reasons,
                    ledger_event_id, gateway_event_id, ledger_version, gateway_version,
                    input_fingerprint, rules_hash
                ) VALUES (%s::uuid, %s, %s, %s, %s, %s, %s::uuid, %s::uuid, %s, %s, %s, %s)
                ON CONFLICT (operation_key, revision_number) DO UPDATE SET
                    ledger_event_id = COALESCE(EXCLUDED.ledger_event_id, reconciliation_revision.ledger_event_id),
                    gateway_event_id = COALESCE(EXCLUDED.gateway_event_id, reconciliation_revision.gateway_event_id),
                    ledger_version = COALESCE(EXCLUDED.ledger_version, reconciliation_revision.ledger_version),
                    gateway_version = COALESCE(EXCLUDED.gateway_version, reconciliation_revision.gateway_version),
                    input_fingerprint = EXCLUDED.input_fingerprint;
                """,
                (
                    revision_id, operation_key, new_revision, decision.match_status.value, decision.primary_reason,
                    decision.all_reasons, ledger_id, gateway_id, ledger_ver, gateway_ver, decision.input_fingerprint, decision.rules_hash,
                ),
            )

        # Exception Case Management
        if decision.match_status in (MatchStatus.BREAK, MatchStatus.BLOCKED_DATA_QUALITY):
            break_type_val = decision.break_type.value if decision.break_type else "BREAK"
            case_id = str(uuid.uuid4())
            if is_sqlite(conn):
                cur.execute(
                    """
                    INSERT INTO exception_case (case_id, operation_key, break_type, status, opened_at, last_updated_at)
                    VALUES (%s, %s, %s, 'OPEN', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
                    ON CONFLICT (operation_key) DO UPDATE SET break_type = EXCLUDED.break_type, status = 'OPEN', last_updated_at = CURRENT_TIMESTAMP;
                    """,
                    (case_id, operation_key, break_type_val),
                )
            else:
                cur.execute(
                    """
                    INSERT INTO exception_case (case_id, operation_key, break_type, status, opened_at, last_updated_at)
                    VALUES (%s::uuid, %s, %s, 'OPEN', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
                    ON CONFLICT (operation_key) WHERE status IN ('OPEN', 'ACKNOWLEDGED', 'ESCALATED')
                    DO UPDATE SET break_type = EXCLUDED.break_type, last_updated_at = CURRENT_TIMESTAMP;
                    """,
                    (case_id, operation_key, break_type_val),
                )
        elif decision.match_status in (MatchStatus.MATCHED, MatchStatus.MATCHED_FAILED):
            cur.execute(
                """
                UPDATE exception_case
                SET status = 'RESOLVED', resolved_at = CURRENT_TIMESTAMP, last_updated_at = CURRENT_TIMESTAMP
                WHERE operation_key = %s AND status IN ('OPEN', 'ACKNOWLEDGED', 'ESCALATED');
                """,
                (operation_key,),
            )

        # Transactional Outbox
        outbox_id = str(uuid.uuid4())
        if is_sqlite(conn):
            cur.execute(
                """
                INSERT INTO export_outbox (outbox_id, item_type, item_id, destination, status)
                VALUES (%s, 'RECONCILIATION_REVISION', %s, 'S3_PARQUET', 'PENDING');
                """,
                (outbox_id, f"{operation_key}:{new_revision}"),
            )
        else:
            cur.execute(
                """
                INSERT INTO export_outbox (outbox_id, item_type, item_id, destination, status)
                VALUES (%s::uuid, 'RECONCILIATION_REVISION', %s, 'S3_PARQUET', 'PENDING');
                """,
                (outbox_id, f"{operation_key}:{new_revision}"),
            )

        # Complete processing work
        if work_id:
            if is_sqlite(conn):
                cur.execute(
                    """
                    UPDATE processing_work
                    SET status = 'COMPLETED', updated_at = CURRENT_TIMESTAMP
                    WHERE work_id = %s;
                    """,
                    (work_id,),
                )
            else:
                cur.execute(
                    """
                    UPDATE processing_work
                    SET status = 'COMPLETED', updated_at = CURRENT_TIMESTAMP
                    WHERE work_id = %s::uuid;
                    """,
                    (work_id,),
                )

    return new_revision


def get_overdue_pending_operations(conn: Any, evaluation_time: datetime, limit: int = 10) -> List[Dict[str, Any]]:
    """
    Queries overdue pending operations for the deadline worker using FOR UPDATE SKIP LOCKED.
    """
    eval_str = evaluation_time.isoformat()
    with conn.cursor() as cur:
        if is_sqlite(conn):
            cur.execute(
                """
                SELECT operation_key, bank_id, channel, txn_ref, operation_id, due_at, pending_since
                FROM operation_state
                WHERE match_status LIKE 'PENDING%%' AND due_at <= %s
                ORDER BY due_at ASC
                LIMIT %s;
                """,
                (eval_str, limit),
            )
        else:
            cur.execute(
                """
                SELECT operation_key, bank_id, channel, txn_ref, operation_id, due_at, pending_since
                FROM operation_state
                WHERE match_status LIKE 'PENDING%%' AND due_at <= %s
                ORDER BY due_at ASC
                LIMIT %s
                FOR UPDATE SKIP LOCKED;
                """,
                (evaluation_time, limit),
            )
        rows = cur.fetchall()
        res = []
        for r in rows:
            d = dict(r)
            if isinstance(d["due_at"], str):
                d["due_at"] = datetime.fromisoformat(d["due_at"])
            if isinstance(d["pending_since"], str):
                d["pending_since"] = datetime.fromisoformat(d["pending_since"])
            res.append(d)
        return res
