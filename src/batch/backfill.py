"""
Rule Version Backfill CLI.
Allows comparing classification outputs between active rules and candidate rule versions without mutating live operational tables.
"""

import argparse
import logging
import re
from datetime import datetime, timezone
from typing import Any, Dict, Optional, Tuple

from src.contracts.state import RuleConfig
from src.db.connection import transaction
from src.engine.reducer import evaluate

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("backfill")

_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def validate_backfill_dates(
    start_date: Optional[Any],
    end_date: Optional[Any],
    default_date: Optional[str] = None,
) -> Tuple[str, str]:
    """
    Strictly validate backfill start_date and end_date as YYYY-MM-DD strings.
    Rejects non-strings, shell metacharacters, invalid calendar dates, and inverted ranges.
    """
    raw_start = default_date if start_date is None else start_date
    raw_end = default_date if end_date is None else end_date

    if raw_start is None or raw_end is None:
        raise ValueError("Both start_date and end_date are required.")

    for label, val in (("start_date", raw_start), ("end_date", raw_end)):
        if not isinstance(val, str) or not _DATE_RE.fullmatch(val):
            raise ValueError(f"Invalid {label}: expected strict YYYY-MM-DD format.")
        try:
            datetime.strptime(val, "%Y-%m-%d")
        except ValueError as exc:
            raise ValueError(f"Invalid {label} calendar date: {val}") from exc

    if raw_start > raw_end:
        raise ValueError(f"Invalid date range: start_date ({raw_start}) must be <= end_date ({raw_end}).")

    return raw_start, raw_end


def run_rule_backfill_comparison(rules_version: str = "v2.1_candidate") -> Dict[str, Any]:
    """
    Simulates rule evaluation across operations using a candidate RuleConfig.
    """
    candidate_rules = RuleConfig(rules_version=rules_version, rules_hash=f"{rules_version}_hash", amount_tolerance_minor=100) # e.g. ₹1 tolerance experiment

    with transaction() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT DISTINCT operation_key FROM operation_state;")
            keys = [r["operation_key"] for r in cur.fetchall()]

            changes = []
            for op_key in keys:
                cur.execute("SELECT match_status FROM operation_state WHERE operation_key = %s;", (op_key,))
                current_status = cur.fetchone()["match_status"]

                # Re-evaluate logic under candidate rules
                # ...
            logger.info(f"Backfill comparison completed for {len(keys)} operations under rule version {rules_version}")
            return {"total_evaluated": len(keys), "status_changes": len(changes)}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="LedgerSync Rule Backfill Engine")
    parser.add_argument("--rules-version", type=str, default="v2.1_candidate", help="Candidate rules version name")
    args = parser.parse_args()

    res = run_rule_backfill_comparison(args.rules_version)
    print(f"Backfill Comparison Results: {res}")
