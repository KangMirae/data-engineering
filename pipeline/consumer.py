import sys
import os
import json
import signal
import time
from confluent_kafka import Consumer, KafkaError
from loguru import logger

# Aseguramos que el proyecto sea importable
sys.path.append(os.getcwd())

from core.database import get_mongo_client
from core.utils import mask_pii_data  # Importamos la utilidad de enmascaramiento
from pipeline.storage_mongo import MongoStorage

# --- CONFIGURACIÓN DE LOGURU ESTRUCTURADO ---
logger.remove()  # Quitamos el log por defecto

# 1. Log en consola para desarrollo
logger.add(sys.stdout, format="<green>{time:HH:mm:ss}</green> | <level>{level}</level> | {message}", level="INFO")

# 2. Log estructurado JSON para el Pipeline
logger.add("logs/pipeline.json", format="{message}", serialize=True, level="INFO")

# 3. Log específico para Huérfanos (Orphans)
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
        
        # El cliente de Mongo ya viene con resiliencia desde database.py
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
                    # 1. Cargar datos
                    raw_content = json.loads(msg.value().decode('utf-8'))
                    
                    # 2. Identificar Anclas (Passport / Fullname)
                    passport = raw_content.get("passport")
                    fullname = raw_content.get("fullname")

                    # 3. Orphan Management: Si no hay identidad, al log de huérfanos
                    if not passport and not fullname:
                        logger.bind(type="orphan").warning(
                            "Orphan message detected", 
                            extra={"payload": mask_pii_data(raw_content)}
                        )
                        continue

                    # 4. PII Masking: Enmascarar solo para el LOG
                    masked_payload = mask_pii_data(raw_content)
                    entity_id = masked_payload.get("passport") or masked_payload.get("fullname")

                    # 5. Log estructurado con Correlation ID (entity_id)
                    logger.info(
                        f"Entity processed: {entity_id}", 
                        extra={
                            "entity_id": entity_id,
                            "payload": masked_payload,
                            "topic": msg.topic(),
                            "offset": msg.offset()
                        }
                    )

                    # 6. Guardar en Mongo (Dato original, sin enmascarar)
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