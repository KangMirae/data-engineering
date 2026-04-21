# pipeline/storage_mongo.py
import time
from loguru import logger
from core.database import get_mongo_client

class MongoStorage:
    def __init__(self):
        self.client = get_mongo_client()
        self.db = self.client['hr_pro']
        self.collection = self.db['raw_messages']
        self._setup_indexes()

    def _setup_indexes(self):
        try:
            # 1. Index for sorting by collection time
            self.collection.create_index([("ingested_at", -1)])
            # 2. Payload internal field index for quickly finding specific fragments
            # (Since the data has been verified, create indexes for passport and fullname)
            self.collection.create_index([("payload.passport", 1)], sparse=True)
            self.collection.create_index([("payload.fullname", 1)], sparse=True)
            logger.info("✅ MongoDB index setup completed...")
        except Exception as e:
            logger.error(f"❌ Index setup failed : {e}")

    def insert_raw(self, raw_payload, topic, partition, offset):
        document = {
            "payload": raw_payload,
            "ingested_at": time.time(),
            "kafka_metadata": {
                "topic": topic,
                "partition": partition,
                "offset": offset
            }
        }
        try:
            self.collection.insert_one(document)
        except Exception as e:
            logger.error(f"MongoDB Insert Fail: {e}")