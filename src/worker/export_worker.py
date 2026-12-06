"""
Asynchronous Export Worker.
Processes export_outbox entries and writes durable Parquet archive files to local object storage / S3.
"""

import hashlib
import json
import logging
import os
import time
from datetime import datetime, timezone
from typing import List, Dict, Any, Optional

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from src.db.connection import transaction, is_sqlite

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("export_worker")

EXPORT_DIR = os.getenv("EXPORT_DIR", os.getenv("OBJECT_STORAGE_DIR", "./data/s3_storage"))


def compute_manifest_token(value: str, length: int = 32) -> str:
    """Compute a deterministic SHA-256 hex token truncated to the requested length."""
    return hashlib.sha256(value.encode("utf-8")).hexdigest()[:length]


class ExportWorker:
    def __init__(self, export_dir: str = EXPORT_DIR, poll_interval_seconds: float = 3.0):
        self.export_dir = export_dir
        self.poll_interval_seconds = poll_interval_seconds
        os.makedirs(self.export_dir, exist_ok=True)

    def process_pending_outbox(self, batch_limit: int = 50) -> int:
        """
        Claims pending outbox entries, formats Parquet files, updates export manifests, and completes outbox items.
        """
        with transaction() as conn:
            with conn.cursor() as cur:
                # Lock pending outbox items
                if is_sqlite(conn):
                    cur.execute(
                        """
                        SELECT outbox_id, item_type, item_id, created_at
                        FROM export_outbox
                        WHERE status = 'PENDING'
                        ORDER BY created_at ASC
                        LIMIT %s;
                        """,
                        (batch_limit,),
                    )
                else:
                    cur.execute(
                        """
                        SELECT outbox_id, item_type, item_id, created_at
                        FROM export_outbox
                        WHERE status = 'PENDING'
                        ORDER BY created_at ASC
                        LIMIT %s
                        FOR UPDATE SKIP LOCKED;
                        """,
                        (batch_limit,),
                    )
                items = cur.fetchall()

                if not items:
                    return 0

                outbox_ids = [str(it["outbox_id"]) for it in items]
                item_ids = [str(it["item_id"]) for it in items if it["item_type"] == "RECONCILIATION_REVISION"]

                # Parse specific operation_key and revision_number pairs
                revision_pairs = []
                for item_id in item_ids:
                    if ":" in item_id:
                        op_key, rev_str = item_id.rsplit(":", 1)
                        try:
                            revision_pairs.append((op_key, int(rev_str)))
                        except ValueError:
                            pass

                rows = []
                for op_key, rev_num in revision_pairs:
                    cur.execute(
                        """
                        SELECT r.revision_id, r.operation_key, r.revision_number, r.match_status, r.primary_reason,
                               r.ledger_version, r.gateway_version, r.input_fingerprint, r.rules_hash, r.evaluated_at,
                               o.bank_id, o.channel, o.txn_ref, o.operation_id, o.amount_minor, o.currency
                        FROM reconciliation_revision r
                        JOIN operation_state o ON r.operation_key = o.operation_key
                        WHERE r.operation_key = %s AND r.revision_number = %s;
                        """,
                        (op_key, rev_num),
                    )
                    r = cur.fetchone()
                    if r:
                        d = dict(r)
                        if isinstance(d.get("evaluated_at"), datetime):
                            d["evaluated_at"] = d["evaluated_at"].isoformat()
                        rows.append(d)

                if rows:
                    df = pd.DataFrame(rows)
                    timestamp_str = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
                    manifest_id = compute_manifest_token(outbox_ids[0], length=8)
                    filename = f"reconciliation_revisions_{timestamp_str}_{manifest_id}.parquet"
                    filepath = os.path.join(self.export_dir, filename)

                    # Write Parquet file
                    table = pa.Table.from_pandas(df)
                    pq.write_table(table, filepath)

                    # Calculate file metadata
                    file_bytes = os.path.getsize(filepath)
                    with open(filepath, "rb") as f:
                        sha256_hash = hashlib.sha256(f.read()).hexdigest()

                    # Insert manifest
                    object_key = f"curated/reconciled/{filename}"
                    manifest_uuid = compute_manifest_token(object_key, length=32)
                    if is_sqlite(conn):
                        cur.execute(
                            """
                            INSERT INTO export_manifest (manifest_id, object_key, item_count, sha256_checksum, bytes_size)
                            VALUES (%s, %s, %s, %s, %s)
                            ON CONFLICT (object_key) DO NOTHING;
                            """,
                            (manifest_uuid, object_key, len(rows), sha256_hash, file_bytes),
                        )
                    else:
                        cur.execute(
                            """
                            INSERT INTO export_manifest (object_key, item_count, sha256_checksum, bytes_size)
                            VALUES (%s, %s, %s, %s)
                            ON CONFLICT (object_key) DO NOTHING;
                            """,
                            (object_key, len(rows), sha256_hash, file_bytes),
                        )

                # Update outbox items status
                for oid in outbox_ids:
                    if is_sqlite(conn):
                        cur.execute(
                            """
                            UPDATE export_outbox
                            SET status = 'EXPORTED', exported_at = CURRENT_TIMESTAMP
                            WHERE outbox_id = %s;
                            """,
                            (oid,),
                        )
                    else:
                        cur.execute(
                            """
                            UPDATE export_outbox
                            SET status = 'EXPORTED', exported_at = CURRENT_TIMESTAMP
                            WHERE outbox_id = %s::uuid;
                            """,
                            (oid,),
                        )

                logger.info(f"Successfully exported {len(outbox_ids)} outbox items to {self.export_dir}")
                return len(outbox_ids)


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Export Worker")
    parser.add_argument("--once", action="store_true", help="Process pending outbox items once and exit")
    args = parser.parse_args()

    worker = ExportWorker()
    if args.once:
        processed = worker.process_pending_outbox()
        logger.info(f"Export Worker completed single run. Processed {processed} items.")
    else:
        logger.info("Starting Export Worker loop...")
        while True:
            count = worker.process_pending_outbox()
            if count == 0:
                time.sleep(worker.poll_interval_seconds)

