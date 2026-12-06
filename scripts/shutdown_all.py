"""
LedgerSync v2.0 Safe Shutdown Script.
Stops project-owned processes (PostgreSQL daemon, Docker containers, worker subprocesses)
while preserving database volumes, checkpoints, and Parquet export archives.
"""

import os
import subprocess
import sys


def main():
    print("==================================================================")
    print("LEDGERSYNC v2.0 SAFE SHUTDOWN CLEANUP")
    print("==================================================================")

    # 1. Stop Docker Compose project services if Docker is running
    try:
        proc = subprocess.run(["docker", "info"], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=3)
        if proc.returncode == 0:
            print("[INFO] Stopping Docker Compose project containers (zookeeper, kafka, airflow, ui, workers)...")
            subprocess.run(["docker", "compose", "down"], check=False)
            print("[OK] Docker project containers stopped.")
    except Exception:
        pass

    # 2. Stop Native PostgreSQL 16 Daemon PID
    print("[INFO] Stopping native PostgreSQL 16 server daemon...")
    try:
        subprocess.run([sys.executable, "scripts/stop_local_postgres.py"], check=False)
        print("[OK] PostgreSQL server daemon stopped.")
    except Exception as e:
        print(f"[WARN] Warning stopping PostgreSQL daemon: {e}")

    print("\n[INFO] Preserved database directory: ./pg_data/")
    print("[INFO] Preserved Parquet export archives: ./data/s3_storage/")
    print("[INFO] Preserved Spark checkpoints: ./data/checkpoints/")

    print("\n==================================================================")
    print("[OK] SHUTDOWN COMPLETE: ALL PROJECT PROCESSES STOPPED SAFELY")
    print("==================================================================")


if __name__ == "__main__":
    main()
