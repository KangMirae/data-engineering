# core/database.py
"""
Thin database accessors (PostgreSQL, MongoDB, Redis) with retry-on-transient-failure.

Loads environment variables from ``.env`` at import time via ``python-dotenv`` so CLI scripts
and the pipeline process share the same configuration as long as the working directory allows discovery.
"""
import os
import time
import functools
import psycopg2
import redis
from pymongo import MongoClient
from pymongo.errors import ConfigurationError, OperationFailure
from psycopg2 import OperationalError as PgOperationalError, DatabaseError
from loguru import logger
from dotenv import load_dotenv

load_dotenv()

# --- Singleton instances ---
_mongo_client = None
_redis_client = None

# --- Non-retryable exceptions (wrong credentials, config errors) ---
NON_RETRYABLE = (
    ConfigurationError,      # MongoDB
    OperationFailure,        # MongoDB auth failure
    psycopg2.errors.InvalidPassword,  # PostgreSQL
)

def _send_alert(func_name: str, error: Exception):
    """
    Hook for external alerting (Grafana/Slack).
    Replace the body with actual integration when ready.
    """
    logger.critical(f"🚨 ALERT: {func_name} failed after all retries. Error: {error}")
    # TODO: requests.post(SLACK_WEBHOOK_URL, json={"text": ...})

def with_retries(func):
    """Decorator for exponential backoff retries with non-retryable exception bypass."""
    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        max_retries = 3
        delay = 2
        for i in range(max_retries):
            try:
                return func(*args, **kwargs)
            except NON_RETRYABLE as e:
                # credentials / config errors → no point retrying
                logger.critical(f"❌ Non-retryable error in {func.__name__}: {e}")
                raise
            except Exception as e:
                if i == max_retries - 1:
                    _send_alert(func.__name__, e)
                    raise
                logger.warning(f"⚠️ {func.__name__} failed. Retrying in {delay}s... ({i+1}/{max_retries})")
                time.sleep(delay)
                delay *= 2
    return wrapper

# --- PostgreSQL ---
@with_retries
def get_pg_connection():
    """Return a new psycopg2 connection (not pooled — callers should close promptly)."""
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        database=os.getenv("POSTGRES_DB"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD"),
        port=os.getenv("POSTGRES_PORT", 5432)
    )
    return conn

# --- MongoDB (Singleton) ---
def mongo_uri_from_env() -> str:
    """
    Build MongoDB URI from ``MONGO_*`` (and optional ``MONGO_AUTH_SOURCE``).

    With user+password (e.g. root user in Docker), ``authSource`` defaults to ``admin``.
    Without credentials, uses an unauthenticated URI (typical local dev).
    """
    user = os.getenv("MONGO_USER")
    password = os.getenv("MONGO_PASSWORD")
    host = os.getenv("MONGO_HOST", "localhost")
    port = os.getenv("MONGO_PORT", "27017")
    if user and password:
        auth_source = os.getenv("MONGO_AUTH_SOURCE", "admin")
        return f"mongodb://{user}:{password}@{host}:{port}/?authSource={auth_source}"
    return f"mongodb://{host}:{port}/"


@with_retries
def get_mongo_client():
    """Singleton MongoClient configured from ``MONGO_*`` environment variables."""
    global _mongo_client
    if _mongo_client is not None:
        return _mongo_client

    uri = mongo_uri_from_env()
    client = MongoClient(uri, serverSelectionTimeoutMS=5000)
    client.admin.command("ping")

    _mongo_client = client
    return _mongo_client

# --- Redis (Singleton) ---
@with_retries
def get_redis_client():
    """Singleton Redis client with ``decode_responses=True`` for string payloads."""
    global _redis_client
    if _redis_client is not None:
        return _redis_client

    r = redis.Redis(
        host=os.getenv("REDIS_HOST", "localhost"),
        port=int(os.getenv("REDIS_PORT", 6379)),
        password=os.getenv("REDIS_PASSWORD"),
        decode_responses=True,
        socket_timeout=5
    )
    r.ping()

    _redis_client = r
    return _redis_client