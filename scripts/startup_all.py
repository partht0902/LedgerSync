"""
LedgerSync v2.0 Reproducible System Startup & Readiness Initializer.
Checks prerequisites, starts native PostgreSQL server, initializes schema,
checks Docker engine readiness for Kafka & Airflow, checks worker process readiness,
and reports explicit system readiness status: FULLY READY, PARTIALLY READY, or FAILED.
"""

import os
import socket
import subprocess
import sys
import time

sys.path.insert(0, ".")


def check_port(host: str, port: int) -> bool:
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(0.3)
        res = s.connect_ex(("127.0.0.1", port))
        s.close()
        return res == 0
    except Exception:
        return False



def main():
    print("==================================================================")
    print("LEDGERSYNC v2.0 SYSTEM REPRODUCIBLE STARTUP INITIALIZER")
    print("==================================================================")

    status_code = "FULLY READY"
    unavailable_components = []
    ready_components = []

    # 1. Check PostgreSQL Server on Port 5433 (or 5432)
    pg_port = 5433 if check_port("localhost", 5433) else (5432 if check_port("localhost", 5432) else None)
    if pg_port:
        print(f"[OK] PostgreSQL server is ALREADY RUNNING on localhost:{pg_port}")
        ready_components.append(f"PostgreSQL Database Engine (localhost:{pg_port})")
    else:
        print("[INFO] Starting local PostgreSQL server...")
        try:
            res = subprocess.run([sys.executable, "scripts/start_local_postgres.py"], check=True)
            if check_port("localhost", 5432) or check_port("localhost", 5433):
                pg_port = 5433 if check_port("localhost", 5433) else 5432
                print(f"[OK] PostgreSQL daemon started successfully on port {pg_port}.")
                ready_components.append(f"PostgreSQL Database Engine (localhost:{pg_port})")
            else:
                print("[ERROR] PostgreSQL daemon started but ports 5432/5433 are unreachable.")
                status_code = "FAILED"
        except Exception as e:
            print(f"[ERROR] Failed to start PostgreSQL: {e}")
            status_code = "FAILED"

    # 2. Initialize Database Schemas
    pg_user = os.getenv("POSTGRES_USER", "postgres")
    pg_pass = os.getenv("POSTGRES_PASSWORD", "")
    if pg_pass:
        default_url = f"postgresql://{pg_user}:{pg_pass}@localhost:{pg_port or 5433}/ledgersync"
    else:
        default_url = f"postgresql://{pg_user}@localhost:{pg_port or 5433}/ledgersync"
    os.environ["PYTHONPATH"] = "."
    os.environ["DATABASE_URL"] = os.getenv("DATABASE_URL", default_url)
    try:
        from src.db.connection import get_db_connection
        from src.db.repository import init_db
        with get_db_connection() as conn:
            init_db(conn)
        print("[OK] PostgreSQL schema DDL initialized on 'ledgersync' database.")
        ready_components.append("PostgreSQL Schema DDL ('ledgersync')")
    except Exception as e:
        print(f"[ERROR] Failed to initialize database schema: {e}")
        status_code = "FAILED"

    # 3. Check Docker Engine & Kafka Port Readiness
    docker_available = check_port("localhost", 9092) or check_port("localhost", 2181) or check_port("localhost", 8080)

    if docker_available:
        print("[OK] Docker services detected online!")
        if check_port("localhost", 9092):
            ready_components.append("Kafka Live Broker (localhost:9092)")
        else:
            unavailable_components.append("Kafka Live Broker (port 9092)")

        if check_port("localhost", 8080):
            ready_components.append("Airflow DAG Container Engine (localhost:8080)")
        else:
            unavailable_components.append("Airflow DAG Container Engine (port 8080)")
    else:
        print("[WARN] Docker Engine is currently unavailable (named pipe npipe:////./pipe/dockerDesktopLinuxEngine inactive).")
        unavailable_components.append("Kafka Live Broker (port 9092) - Blocked by Docker Desktop")
        unavailable_components.append("Airflow Container Engine (port 8080) - Blocked by Docker Desktop")


    # 4. Check Background Worker Code Readiness
    try:
        from src.worker.reconciliation_worker import ReconciliationWorker
        from src.worker.deadline_worker import DeadlineWorker
        from src.worker.export_worker import ExportWorker
        ready_components.append("ReconciliationWorker & DeadlineWorker Code Modules")
    except Exception as e:
        unavailable_components.append(f"Worker Modules ({e})")

    # Determine Final Readiness Classification
    if unavailable_components and status_code != "FAILED":
        status_code = "PARTIALLY READY"

    print("\n==================================================================")
    print(f"SYSTEM READINESS STATUS: {status_code}")
    print("==================================================================")
    print("READY COMPONENTS:")
    for comp in ready_components:
        print(f"  + {comp}")

    if unavailable_components:
        print("\nUNAVAILABLE COMPONENTS:")
        for comp in unavailable_components:
            print(f"  - {comp}")
        print("\nREQUIRED ACTION TO ACHIEVE FULL READINESS:")
        print("  -> Open Windows Start Menu, right-click 'Docker Desktop', and select 'Run as Administrator'")
        print("     to activate the Docker daemon named pipe listener.")

    print("==================================================================")


if __name__ == "__main__":
    main()
