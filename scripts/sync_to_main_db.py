"""
Helper script to mirror verified live test transactions to the main application DB.
Requires explicit --confirm CLI flag and ALLOW_DESTRUCTIVE_SYNC=true environment variable.
"""

import argparse
import os
import sys

sys.path.insert(0, os.path.abspath("."))
import psycopg
from psycopg import sql
from psycopg.rows import dict_row
from src.db.repository import init_db

TABLES = (
    "raw_delivery",
    "processing_work",
    "canonical_event",
    "event_alias",
    "event_conflict",
    "quarantine",
    "operation_state",
    "reconciliation_revision",
    "exception_case",
    "exception_audit",
    "export_outbox",
    "export_manifest",
    "reconciliation_run",
    "report_result",
)


def sync_test_to_main(confirm: bool = False) -> None:
    """Copy rows from TEST_DATABASE_URL into DATABASE_URL after explicit destructive safeguards."""
    if not confirm:
        raise PermissionError("Refusing destructive sync: pass --confirm to authorize TRUNCATE TABLE CASCADE.")
    if os.getenv("ALLOW_DESTRUCTIVE_SYNC", "").lower() != "true":
        raise PermissionError("Refusing destructive sync: set ALLOW_DESTRUCTIVE_SYNC=true to authorize.")

    test_db_url = os.getenv("TEST_DATABASE_URL")
    main_db_url = os.getenv("DATABASE_URL")
    if not test_db_url or not main_db_url:
        raise ValueError("Both TEST_DATABASE_URL and DATABASE_URL environment variables must be set.")

    print("WARNING: Truncating all tables in target DATABASE_URL and replacing with TEST_DATABASE_URL data.")

    with psycopg.connect(test_db_url, row_factory=dict_row) as conn_test, psycopg.connect(
        main_db_url, row_factory=dict_row
    ) as conn_main:
        init_db(conn_main)

        with conn_test.cursor() as cur_test, conn_main.cursor() as cur_main:
            for tbl in reversed(TABLES):
                cur_main.execute(sql.SQL("TRUNCATE TABLE {} CASCADE;").format(sql.Identifier(tbl)))

            for tbl in TABLES:
                cur_test.execute(sql.SQL("SELECT * FROM {};").format(sql.Identifier(tbl)))
                rows = cur_test.fetchall()
                print(f"Syncing {len(rows)} rows for {tbl}...")
                for r in rows:
                    cols = list(r.keys())
                    col_identifiers = sql.SQL(", ").join(sql.Identifier(c) for c in cols)
                    placeholders = sql.SQL(", ").join(sql.Placeholder(c) for c in cols)
                    insert_query = sql.SQL(
                        "INSERT INTO {} ({}) VALUES ({}) ON CONFLICT DO NOTHING;"
                    ).format(sql.Identifier(tbl), col_identifiers, placeholders)
                    cur_main.execute(insert_query, r)

        conn_main.commit()
    print("Main DB synchronized successfully!")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Mirror TEST_DATABASE_URL data into DATABASE_URL (destructive).")
    parser.add_argument("--confirm", action="store_true", help="Explicitly confirm truncating target tables.")
    args = parser.parse_args()
    sync_test_to_main(confirm=args.confirm)
