import os
import time
import psycopg2
import redis
from pymongo import MongoClient
from loguru import logger
from dotenv import load_dotenv

load_dotenv()

def with_retries(func):
    """Decorator for exponential backoff retries"""
    def wrapper(*args, **kwargs):
        max_retries = 5
        delay = 2
        for i in range(max_retries):
            try:
                return func(*args, **kwargs)
            except Exception as e:
                if i == max_retries - 1:
                    logger.critical(f"❌ Final attempt failed for {func.__name__}: {e}")
                    raise e
                logger.warning(f"⚠️ {func.__name__} failed. Retrying in {delay}s... ({i+1}/{max_retries})")
                time.sleep(delay)
                delay *= 2
    return wrapper

@with_retries
def get_pg_connection():
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        database=os.getenv("POSTGRES_DB"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD"),
        port=os.getenv("POSTGRES_PORT", 5432)
    )
    return conn

@with_retries
def get_mongo_client():
    # Cargamos las variables del .env
    user = os.getenv("MONGO_USER")
    password = os.getenv("MONGO_PASSWORD")
    host = os.getenv("MONGO_HOST", "localhost")
    port = os.getenv("MONGO_PORT", "27017")
    
    # Construimos la URI con seguridad
    uri = f"mongodb://{user}:{password}@{host}:{port}/"
    client = MongoClient(uri, serverSelectionTimeoutMS=5000)
    
    # Esta línea es la que fallaba: ahora usará 'admin' y 'hrpro_secret'
    client.admin.command('ping') 
    return client

@with_retries
def get_redis_client():
    r = redis.Redis(
        host=os.getenv("REDIS_HOST", "localhost"),
        port=int(os.getenv("REDIS_PORT", 6379)),
        password=os.getenv("REDIS_PASSWORD"), # Añadido por seguridad
        decode_responses=True,
        socket_timeout=5
    )
    r.ping()
    return r