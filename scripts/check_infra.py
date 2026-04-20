# scripts/check_infra.py
import sys
import os

sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from core.database import get_pg_connection, get_mongo_client, get_redis_client

def run_test():
    print("🚀 [Infra Check] Starting...")
    
    # 1. Postgres
    try:
        conn = get_pg_connection()
        print("✅ PostgreSQL connection successful")
        conn.close()
    except Exception as e:
        print(f"❌ PostgreSQL connection failed: {e}")

    # 2. MongoDB
    try:
        client = get_mongo_client()
        client.admin.command('ping')
        print("✅ MongoDB connection successful")
    except Exception as e:
        print(f"❌ MongoDB connection failed: {e}")

    # 3. Redis
    try:
        r = get_redis_client()
        if r.ping():
            print("✅ Redis connection successful")
    except Exception as e:
        print(f"❌ Redis connection failed: {e}")

if __name__ == "__main__":
    run_test()