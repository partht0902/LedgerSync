"""
Helper script to stop the local PostgreSQL 16 server daemon using pg_ctl.exe.
"""

import os
import subprocess
import sys

PG_DIR = os.path.abspath("pg_dist/pgsql/bin")
DATA_DIR = os.path.abspath("pg_data")
PG_CTL = os.path.join(PG_DIR, "pg_ctl.exe")


def stop_postgres():
    if not os.path.exists(PG_CTL):
        print(f"[WARN] pg_ctl.exe not found at {PG_CTL}.")
        return

    if os.path.exists(DATA_DIR):
        print(f"[INFO] Stopping PostgreSQL server daemon at {DATA_DIR}...")
        res = subprocess.run([PG_CTL, "-D", DATA_DIR, "stop", "-m", "fast"], capture_output=True, text=True)
        print(res.stdout)
        if res.returncode == 0:
            print("[OK] Local PostgreSQL server stopped successfully.")
        else:
            print(f"[INFO] pg_ctl output: {res.stderr.strip() or res.stdout.strip()}")
    else:
        print("[INFO] No PostgreSQL data directory found.")


if __name__ == "__main__":
    stop_postgres()
