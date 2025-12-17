import paho.mqtt.client as mqtt
import json
import time
import random
import sys
from datetime import datetime

# Broker address
BROKER = sys.argv[1] if len(sys.argv) > 1 else "localhost"
PORT = 1883

client = mqtt.Client()

def on_connect(client, userdata, flags, rc):
    print(f"Connected to MQTT Broker {BROKER} with result code {rc}")

client.on_connect = on_connect

try:
    client.connect(BROKER, PORT, 60)
except Exception as e:
    print(f"Could not connect to broker {BROKER}: {e}")
    sys.exit(1)

client.loop_start()

# Simulated Devices
devices = ["modbus-plc-01", "modbus-meter-02"]

print(f"Simulating Modbus Gateway Readings to {BROKER}...")

try:
    while True:
        for dev_id in devices:
            topic = f"modbus/{dev_id}/readings"
            
            # Simulated Payload
            # Simulating a PLC with multiple registers
            payload = {
                "voltage": round(220 + random.random() * 10, 1),
                "current": round(5 + random.random() * 2, 2),
                "power": round(1000 + random.random() * 200, 0),
                "status": "RUNNING"
            }
            
            client.publish(topic, json.dumps(payload))
            print(f"Published Modbus reading for {dev_id}: {payload}")
            
        time.sleep(3)
        
except KeyboardInterrupt:
    print("Stopping...")
    client.loop_stop()
    client.disconnect()
