# pipeline/consumer.py
import sys
import os
import json
import signal
import time
from confluent_kafka import Consumer, KafkaError
from loguru import logger

# import modules from the root of the project
sys.path.append(os.getcwd())

from core.database import get_mongo_client
from core.utils import mask_pii_data  
from pipeline.storage_mongo import MongoStorage

# --- loguru configuration ---
logger.remove()  # remove default logger to avoid duplicate logs

# 1. log for development (console)
logger.add(sys.stdout, format="<green>{time:HH:mm:ss}</green> | <level>{level}</level> | {message}", level="INFO")

# 2. structured log for all processed messages (JSON file)
logger.add("logs/pipeline.json", format="{message}", serialize=True, level="INFO")

# 3. log for orphan messages (JSON file with filter)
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
                    # 1. JSON parsing
                    raw_content = json.loads(msg.value().decode('utf-8'))
                    
                    self.storage.insert_raw(
                        raw_content, 
                        msg.topic(), 
                        msg.partition(), 
                        msg.offset()
                    )

                    # 2. Anchor extraction
                    passport = raw_content.get("passport")
                    fullname = raw_content.get("fullname")
                    address = raw_content.get("address")

                    # 3. Orphan detection (For Pipeline Logic only)
                    if not passport and not fullname and not address:
                        logger.bind(
                            type="orphan",
                            payload=mask_pii_data(raw_content)
                        ).warning("Orphan message detected - Stored in Mongo for later review")
                        continue

                    # 4. PII Masking & Logging 
                    masked_payload = mask_pii_data(raw_content)
                    entity_id = masked_payload.get("passport") or masked_payload.get("fullname")

                    # 5. structured logging with masked payload and metadata
                    logger.info(
                        f"Entity processed: {entity_id}", 
                        extra={
                            "entity_id": entity_id,
                            "payload": masked_payload,
                            "topic": msg.topic(),
                            "offset": msg.offset()
                        }
                    )

                    # 6. save raw content to MongoDB with metadata
                    self.storage.insert_raw(
                        raw_content, 
                        msg.topic(), 
                        msg.partition(), 
                        msg.offset()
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