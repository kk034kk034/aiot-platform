import paho.mqtt.client as mqtt
import json
import time
import random
import sys

# Broker address (use 'emqx' if running inside docker network, 'localhost' if outside)
BROKER = sys.argv[1] if len(sys.argv) > 1 else "localhost"

client = mqtt.Client()
try:
    client.connect(BROKER, 1883, 60)
except Exception as e:
    print(f"Could not connect to broker {BROKER}: {e}")
    sys.exit(1)

print(f"Connected to {BROKER}. Sending data...")

try:
    while True:
        payload = {
            "temperature": round(20 + random.random() * 40, 2), # Up to 60.0
            "humidity": round(50 + random.random() * 20, 2)
        }
        topic = "sensors/dev001/data"
        client.publish(topic, json.dumps(payload))
        print(f"Published to {topic}: {payload}")
        time.sleep(1)
except KeyboardInterrupt:
    print("Stopping...")
    client.disconnect()
