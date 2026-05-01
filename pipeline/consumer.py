# pipeline/consumer.py
import sys
import os
import json
import signal
import time
from confluent_kafka import Consumer, KafkaError
from loguru import logger

sys.path.append(os.getcwd())

from core.utils import mask_pii_data
from pipeline.storage_mongo import MongoStorage
from pipeline.redis_accumulator import RedisAccumulator  # ← AÑADIR

logger.remove()
logger.add(sys.stdout, format="<green>{time:HH:mm:ss}</green> | <level>{level}</level> | {message}", level="INFO")
logger.add("logs/pipeline.json", format="{message}", serialize=True, level="INFO")
logger.add(
    "logs/orphans.json",
    format="{message}",
    serialize=True,
    level="WARNING",
    filter=lambda record: record["extra"].get("type") == "orphan"
)

class BufferedRawIngestor:
    def __init__(self):
        self.conf = {
            'bootstrap.servers': 'localhost:29092',
            'group.id': 'hr-raw-ingestor-v2',
            'auto.offset.reset': 'earliest',
            'enable.auto.commit': True,
            'session.timeout.ms': 30000,
            'max.poll.interval.ms': 300000
        }
        self.consumer = Consumer(self.conf)
        self.topic = 'probando'

        self.storage = MongoStorage()
        self.accumulator = RedisAccumulator()  # ← AÑADIR

        self.running = True
        self.sleep_time = 1

    def stop(self, sig, frame):
        logger.info("🛑 Shutting down ingestor...")
        self.running = False

    def start(self):
        self.consumer.subscribe([self.topic])
        logger.info(f"📡 Ingestor started. Listening to: {self.topic}")

        try:
            while self.running:
                msg = self.consumer.poll(timeout=1.0)

                if msg is None: continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF: continue
                    else:
                        logger.error(f"Kafka Error: {msg.error()}")
                        continue

                try:
                    raw_content = json.loads(msg.value().decode('utf-8'))

                    # PASO 1: guardar raw en MongoDB siempre
                    self.storage.insert_raw(
                        raw_content,
                        msg.topic(),
                        msg.partition(),
                        msg.offset()
                    )

                    passport = raw_content.get("passport")
                    name     = raw_content.get("name")
                    lastname = raw_content.get("lastname")
                    address  = raw_content.get("address")

                    has_identity = passport or (name and lastname) or address

                    if not has_identity:
                        logger.bind(
                            type="orphan",
                            payload=mask_pii_data(raw_content)
                        ).warning("Orphan message detected - no identity anchor found")
                        continue  # guardado en Mongo, pero no procesamos en Redis

                    # PASO 3: acumular en Redis
                    resolved = self.accumulator.process_fragment(raw_content)

                    masked = mask_pii_data(raw_content)
                    # Usar el passport resuelto directamente si el masking no lo encuentra
                    entity_id = masked.get("passport") or masked.get("name") or (f"PAS****{resolved[-2:]}" if resolved else None)                    
                    status = "✅ resolved" if resolved else "🔶 pending bridge"

                    logger.info(
                        f"[{status}] Entity: {entity_id}",
                        extra={
                            "entity_id": entity_id,
                            "resolved_passport": resolved,
                            "payload": masked,
                            "topic": msg.topic(),
                            "offset": msg.offset()
                        }
                    )

                    time.sleep(self.sleep_time)

                except Exception as e:
                    logger.error(f"Failed to process message: {e}")

        finally:
            self.consumer.close()
            logger.info("👋 Ingestor stopped.")

if __name__ == "__main__":
    ingestor = BufferedRawIngestor()
    signal.signal(signal.SIGINT, ingestor.stop)
    signal.signal(signal.SIGTERM, ingestor.stop)
    ingestor.start()