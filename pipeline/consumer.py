import json
import signal
import time
from confluent_kafka import Consumer, KafkaError
from loguru import logger
from core.database import get_mongo_client

logger.add("logs/raw_ingestion.log", rotation="10 MB")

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
        
        self.mongo = get_mongo_client()
        self.db = self.mongo['hr_pro']
        self.collection = self.db['raw_messages']
        
        self.running = True
        self.sleep_time = 0.1 

    def stop(self, sig, frame):
        logger.info("🛑 Shutting down...")
        self.running = False

    def start(self):
        self.consumer.subscribe([self.topic])
        logger.info(f"📡 Starting... (speed limit: {self.sleep_time}s gap)")

        try:
            count = 0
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
                    
                    document = {
                        "payload": raw_content,
                        "ingested_at": time.time(),
                        "offset": msg.offset()
                    }

                    self.collection.insert_one(document)
                    count += 1
                    
                    # 1 log every 10 messages to avoid log flooding
                    if count % 10 == 0:
                        logger.info(f"📥 collecting... (currently {count} messages ingested)")

                   
                    time.sleep(self.sleep_time)

                except Exception as e:
                    logger.error(f"load failed: {e}")

        finally:
            self.consumer.close()
            logger.info("👋 Stopped.")

if __name__ == "__main__":
    ingestor = BufferedRawIngestor()
    signal.signal(signal.SIGINT, ingestor.stop)
    signal.signal(signal.SIGTERM, ingestor.stop)
    ingestor.start()