# scripts/check_infra.py
"""
Infrastructure smoke test for local or CI environments (Postgres, Mongo, Redis, Kafka TCP, logs dir).

Exits 0 even on failures — prints human-readable lines for operators. Used after ``docker compose up``.
"""
import os
import socket
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BACKEND = ROOT / "backend"
for _p in (str(ROOT), str(BACKEND)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from core.database import get_mongo_client, get_pg_connection, get_redis_client


def _kafka_bootstrap() -> tuple[str, int]:
    raw = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
    host, _, port_s = raw.partition(":")
    port = int(port_s or "9092")
    return host.strip() or "localhost", port


def run_test():
    print("[Infra Check] Starting...")

    try:
        conn = get_pg_connection()
        cur = conn.cursor()
        cur.execute(
            "SELECT 1 FROM information_schema.tables "
            "WHERE table_schema='public' AND table_name='employees'"
        )
        ok = cur.fetchone() is not None
        cur.close()
        conn.close()
        print("PostgreSQL: OK" if ok else "PostgreSQL: connected but employees table missing")
    except Exception as e:
        print(f"PostgreSQL: FAILED ({e})")

    try:
        client = get_mongo_client()
        client.admin.command("ping")
        coll = client["hr_pro"]["raw_messages"]
        idx = list(coll.index_information().keys())
        print(f"MongoDB: OK (raw_messages indexes: {len(idx)})")
    except Exception as e:
        print(f"MongoDB: FAILED ({e})")

    try:
        r = get_redis_client()
        if r.ping():
            print("Redis: OK")
    except Exception as e:
        print(f"Redis: FAILED ({e})")

    host, port = _kafka_bootstrap()
    try:
        s = socket.create_connection((host, port), timeout=3)
        s.close()
        print(f"Kafka broker TCP {host}:{port}: OK")
    except OSError as e:
        print(f"Kafka broker TCP {host}:{port}: FAILED ({e})")

    logs_dir = ROOT / "logs"
    if logs_dir.is_dir():
        print(f"logs/ directory: OK ({logs_dir})")
    else:
        print(f"logs/ directory: missing (create {logs_dir})")


if __name__ == "__main__":
    run_test()
