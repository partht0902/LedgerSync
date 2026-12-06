"""
Automated End-to-End Integration Test for LedgerSync v2.0 platform.
Executes unmocked database transactions, state reduction, deadline workers, outbox exports, and batch reporting.
"""

from scripts.demo_e2e import run_e2e_demonstration


def test_full_e2e_integration_flow():
    """
    Executes full E2E demonstration script verifying database state,
    outbox Parquet export, deadline workers, late arrival resolutions, and quality gates.
    """
    import os
    os.environ["ALLOW_TEST_DB_RESET"] = "true"
    run_e2e_demonstration()

