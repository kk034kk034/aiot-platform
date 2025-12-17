import os
import json
import logging
from datetime import datetime
from kafka import KafkaConsumer
import psycopg2
import redis
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:19092')
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'iot-sensor-data')
PG_HOST = os.getenv('PG_HOST', 'localhost')
PG_PORT = os.getenv('PG_PORT', '5433') # Mapped port
PG_DB = os.getenv('PG_DB', 'aiot_telemetry')
PG_USER = os.getenv('PG_USER', 'aiot_user')
PG_PASSWORD = os.getenv('PG_PASSWORD', 'aiot_password')
REDIS_HOST = os.getenv('REDIS_HOST', 'localhost')
REDIS_PORT = os.getenv('REDIS_PORT', '6379')

# Logging setup
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def connect_db():
    conn = psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD
    )
    return conn

def connect_redis():
    return redis.Redis(host=REDIS_HOST, port=int(REDIS_PORT), db=0)

def main():
    logger.info("Starting Ingestion Service...")
    
    # Connect to Redis
    r = connect_redis()
    logger.info("Connected to Redis")

    # Connect to Postgres (TimescaleDB)
    pg_conn = connect_db()
    logger.info("Connected to TimescaleDB")
    
    # Connect to Kafka
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        auto_offset_reset='latest',
        enable_auto_commit=True,
        group_id='ingestion-group',
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )
    logger.info(f"Connected to Kafka, listening on {KAFKA_TOPIC}")

    try:
        cursor = pg_conn.cursor()
        for message in consumer:
            data = message.value
            logger.debug(f"Received message: {data}")
            
            # Expected format: {"device_id": "dev1", "timestamp": 1234567890, "data": {"temp": 25.5, "humidity": 60}}
            # Or flattened: {"device_id": "dev1", "timestamp": ..., "type": "temp", "value": 25.5}
            
            # Let's assume the Bridge sends: 
            # {"device_id": "...", "timestamp": iso_str, "payload": {...}}
            
            device_id = data.get('device_id')
            timestamp = data.get('timestamp', datetime.now().isoformat())
            payload = data.get('payload', {})

            if not device_id:
                logger.warning("Skipping message without device_id")
                continue

            # 1. Update Redis (Last Value)
            # Store the whole payload as JSON
            r.set(f"device:{device_id}:last_value", json.dumps(data))
            r.set(f"device:{device_id}:status", "online")
            r.expire(f"device:{device_id}:status", 60) # Expire status after 60s if no new data

            # 2. Write to TimescaleDB
            # We flatten the payload to store each metric as a row
            # payload: {"temperature": 25.5, "humidity": 60}
            for key, value in payload.items():
                if isinstance(value, (int, float)):
                    query = """
                        INSERT INTO sensor_data (time, device_id, data_type, value, metadata)
                        VALUES (%s, %s, %s, %s, %s);
                    """
                    cursor.execute(query, (timestamp, device_id, key, value, json.dumps(payload)))
            
            pg_conn.commit()
            
    except Exception as e:
        logger.error(f"Error in ingestion loop: {e}")
    finally:
        pg_conn.close()
        consumer.close()

if __name__ == "__main__":
    main()
