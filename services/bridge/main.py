import os
import json
import logging
import time
from datetime import datetime
import paho.mqtt.client as mqtt
from kafka import KafkaProducer
from dotenv import load_dotenv

load_dotenv()

# Configuration
MQTT_BROKER = os.getenv('MQTT_BROKER', 'localhost')
MQTT_PORT = int(os.getenv('MQTT_PORT', 1883))
MQTT_TOPIC = "sensors/+/data"

KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:19092')
KAFKA_TOPIC = os.getenv('KAFKA_TOPIC', 'iot-sensor-data')

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# Kafka Producer
producer = None

def on_connect(client, userdata, flags, rc):
    logger.info(f"Connected to MQTT Broker with result code {rc}")
    # Subscribe to all relevant topics
    topics = [
        ("sensors/+/data", 0),                  # Standard MQTT
        ("application/+/device/+/event/up", 0), # ChirpStack LoRaWAN
        ("modbus/+/readings", 0)                # Modbus Gateway
    ]
    client.subscribe(topics)
    logger.info(f"Subscribed to topics: {[t[0] for t in topics]}")

def on_message(client, userdata, msg):
    try:
        topic = msg.topic
        payload_str = msg.payload.decode('utf-8')
        payload_json = json.loads(payload_str)
        
        device_id = None
        protocol = "unknown"
        normalized_payload = {}
        
        # 1. Standard MQTT: sensors/{device_id}/data
        if topic.startswith("sensors/"):
            parts = topic.split('/')
            if len(parts) >= 3:
                device_id = parts[1]
                protocol = "mqtt"
                normalized_payload = payload_json

        # 2. ChirpStack LoRaWAN: application/{app_id}/device/{dev_eui}/event/up
        elif "application" in topic and "device" in topic and "event/up" in topic:
            # Topic: application/APP_ID/device/DEV_EUI/event/up
            parts = topic.split('/')
            # parts[3] is dev_eui
            device_id = parts[3] 
            protocol = "lora"
            
            # ChirpStack payload structure
            # We want 'object' (decoded payload) and maybe some metadata
            if "object" in payload_json:
                normalized_payload = payload_json["object"]
                # Add metadata if needed
                if "rxInfo" in payload_json:
                    normalized_payload["rssi"] = payload_json["rxInfo"][0].get("rssi")
                    normalized_payload["snr"] = payload_json["rxInfo"][0].get("snr")
            else:
                logger.warning(f"ChirpStack message missing 'object' field: {payload_json}")
                return

        # 3. Modbus: modbus/{device_id}/readings
        elif topic.startswith("modbus/"):
            parts = topic.split('/')
            if len(parts) >= 3:
                device_id = parts[1]
                protocol = "modbus"
                normalized_payload = payload_json

        if device_id and protocol != "unknown":
            # Construct Kafka message
            kafka_msg = {
                "device_id": device_id,
                "protocol": protocol,
                "timestamp": datetime.now().isoformat(),
                "payload": normalized_payload
            }
            
            # Send to Kafka
            if producer:
                producer.send(KAFKA_TOPIC, kafka_msg)
                logger.info(f"Forwarded [{protocol}] msg from {device_id} to Kafka")
        else:
            logger.warning(f"Could not parse topic: {topic}")
            
    except Exception as e:
        logger.error(f"Error processing message: {e}")

def main():
    global producer
    
    # Connect to Kafka
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda x: json.dumps(x).encode('utf-8')
            )
            logger.info("Connected to Kafka Producer")
            break
        except Exception as e:
            logger.error(f"Failed to connect to Kafka: {e}. Retrying in 5s...")
            time.sleep(5)

    # Connect to MQTT
    client = mqtt.Client()
    client.on_connect = on_connect
    client.on_message = on_message
    
    try:
        client.connect(MQTT_BROKER, MQTT_PORT, 60)
        client.loop_forever()
    except Exception as e:
        logger.error(f"MQTT Connection failed: {e}")

if __name__ == "__main__":
    main()
