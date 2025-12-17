import os
import json
import logging
from kafka import KafkaConsumer
import psycopg2
from dotenv import load_dotenv

load_dotenv()

# Configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:19092')
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'iot-sensor-data')
PG_HOST = os.getenv('PG_HOST', 'localhost')
PG_PORT = os.getenv('PG_PORT', '5432')
PG_DB = os.getenv('PG_DB', 'aiot_metadata')
PG_USER = os.getenv('PG_USER', 'aiot_user')
PG_PASSWORD = os.getenv('PG_PASSWORD', 'aiot_password')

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

def main():
    logger.info("Starting AI Analytics Service...")
    
    pg_conn = connect_db()
    logger.info("Connected to Metadata DB")
    
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        auto_offset_reset='latest',
        enable_auto_commit=True,
        group_id='ai-group',
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )
    logger.info(f"Connected to Kafka, listening on {KAFKA_TOPIC}")

    try:
        cursor = pg_conn.cursor()
        for message in consumer:
            data = message.value
            device_id = data.get('device_id')
            payload = data.get('payload', {})
            
            # Simple Anomaly Detection Logic
            # If temperature > 50, trigger alert
            temp = payload.get('temperature')
            if temp and isinstance(temp, (int, float)) and temp > 50:
                logger.warning(f"High temperature detected on {device_id}: {temp}")
                
                # Check if there is already an unresolved alert for this device
                cursor.execute(
                    "SELECT alert_id FROM alerts WHERE device_id = %s AND resolved = FALSE",
                    (device_id,)
                )
                if cursor.fetchone():
                    # Already alerted, skip to avoid spam
                    continue

                # Create Alert
                cursor.execute(
                    """
                    INSERT INTO alerts (device_id, severity, message)
                    VALUES (%s, 'critical', %s)
                    """,
                    (device_id, f"High temperature detected: {temp}°C")
                )
                pg_conn.commit()
                logger.info(f"Alert created for {device_id}")
            
    except Exception as e:
        logger.error(f"Error in AI loop: {e}")
    finally:
        pg_conn.close()
        consumer.close()

if __name__ == "__main__":
    main()
