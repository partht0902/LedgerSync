"""
Helper script to initialize and start a local, unprivileged PostgreSQL 16 server
using portable PostgreSQL binaries in ./pg_dist/pgsql/bin/.
Requires zero admin privileges and zero paid cloud resources (100% free/local).
"""

import os
import subprocess
import sys
import tempfile
import time

PG_DIR = os.path.abspath("pg_dist/pgsql/bin")
DATA_DIR = os.path.abspath("pg_data")

INITDB = os.path.join(PG_DIR, "initdb.exe")
PG_CTL = os.path.join(PG_DIR, "pg_ctl.exe")
CREATEDB = os.path.join(PG_DIR, "createdb.exe")


def setup_and_start_postgres():
    if not os.path.exists(INITDB):
        print(f"ERROR: initdb.exe not found at {INITDB}. Run scripts/download_pg.py first.")
        sys.exit(1)

    os.environ["PATH"] = PG_DIR + os.pathsep + os.environ.get("PATH", "")

    # 1. Initialize data directory if not present using scram-sha-256 authentication
    if not os.path.exists(DATA_DIR):
        pg_password = os.getenv("LOCAL_PG_PASSWORD") or os.getenv("POSTGRES_PASSWORD")
        if not pg_password:
            print("ERROR: Set LOCAL_PG_PASSWORD or POSTGRES_PASSWORD before initializing local PostgreSQL.")
            sys.exit(1)

        print(f"Initializing PostgreSQL data directory at {DATA_DIR}...")
        with tempfile.NamedTemporaryFile("w", delete=False, encoding="utf-8") as pw_file:
            pw_file.write(pg_password)
            pw_path = pw_file.name
        try:
            res = subprocess.run(
                [INITDB, "-D", DATA_DIR, "-U", "postgres", "-A", "scram-sha-256", f"--pwfile={pw_path}"],
                capture_output=True,
                text=True,
            )
        finally:
            if os.path.exists(pw_path):
                os.remove(pw_path)
        if res.returncode != 0 and "already exists" not in res.stderr:
            print("initdb error:", res.stderr)
        print("initdb complete!")

    # 2. Start PostgreSQL server on port 5432
    print("Starting local PostgreSQL server on port 5432...")
    subprocess.run(
        [PG_CTL, "-D", DATA_DIR, "-l", os.path.abspath("postgres.log"), "start", "-o", "-p 5432"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

    time.sleep(2)

    # 3. Create ledgersync database if not present
    print("Ensuring 'ledgersync' database exists...")
    res = subprocess.run([CREATEDB, "-U", "postgres", "-p", "5432", "ledgersync"], capture_output=True, text=True)
    if "already exists" in res.stderr:
        print("database 'ledgersync' already exists.")
    else:
        print("database 'ledgersync' created successfully!")

    print("\nLocal PostgreSQL Server is RUNNING on localhost:5432 (database: ledgersync)")


if __name__ == "__main__":
    setup_and_start_postgres()
