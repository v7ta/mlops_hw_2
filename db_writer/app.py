import os
import json
import logging
import time
from confluent_kafka import Consumer, KafkaError
import psycopg2
from psycopg2.extras import execute_batch

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
SCORING_TOPIC = os.getenv("KAFKA_SCORING_TOPIC", "scoring")

DB_HOST = os.getenv("DB_HOST", "postgres")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "fraud_detection")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASSWORD = os.getenv("DB_PASSWORD", "postgres")


def get_db_connection():
    return psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD
    )


def wait_for_db():
    max_retries = 30
    for i in range(max_retries):
        try:
            conn = get_db_connection()
            conn.close()
            logger.info("Database connection established")
            return True
        except Exception as e:
            logger.warning(f"Waiting for database... ({i+1}/{max_retries})")
            time.sleep(2)
    raise Exception("Could not connect to database")


class DBWriterService:
    def __init__(self):
        self.consumer_config = {
            'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
            'group.id': 'db-writer',
            'auto.offset.reset': 'earliest'
        }
        self.consumer = Consumer(self.consumer_config)
        self.consumer.subscribe([SCORING_TOPIC])
        
    def insert_scores(self, records):
        conn = get_db_connection()
        try:
            with conn.cursor() as cur:
                execute_batch(
                    cur,
                    """
                    INSERT INTO transactions_scores (transaction_id, score, fraud_flag)
                    VALUES (%s, %s, %s)
                    """,
                    records
                )
            conn.commit()
            logger.info(f"Inserted {len(records)} records into database")
        except Exception as e:
            logger.error(f"Error inserting records: {e}")
            conn.rollback()
        finally:
            conn.close()

    def process_messages(self):
        batch = []
        batch_size = 100
        last_flush = time.time()
        flush_interval = 5
        
        while True:
            msg = self.consumer.poll(1.0)
            
            if msg is None:
                if batch and (time.time() - last_flush > flush_interval):
                    self.insert_scores(batch)
                    batch = []
                    last_flush = time.time()
                continue
                
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error(f"Kafka error: {msg.error()}")
                continue
                
            try:
                data = json.loads(msg.value().decode('utf-8'))
                
                if isinstance(data, list):
                    for record in data:
                        batch.append((
                            record.get('transaction_id'),
                            float(record.get('score', 0)),
                            int(record.get('fraud_flag', 0))
                        ))
                else:
                    batch.append((
                        data.get('transaction_id'),
                        float(data.get('score', 0)),
                        int(data.get('fraud_flag', 0))
                    ))
                
                if len(batch) >= batch_size:
                    self.insert_scores(batch)
                    batch = []
                    last_flush = time.time()
                    
            except Exception as e:
                logger.error(f"Error processing message: {e}")


if __name__ == "__main__":
    logger.info('Starting DB Writer service...')
    wait_for_db()
    service = DBWriterService()
    try:
        service.process_messages()
    except KeyboardInterrupt:
        logger.info('Service stopped by user')

