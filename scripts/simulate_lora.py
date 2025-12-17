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
devices = [
    {"dev_eui": "a84041000181babe", "app_id": "app1"},
    {"dev_eui": "a84041000181cafe", "app_id": "app1"}
]

print(f"Simulating ChirpStack LoRaWAN Uplinks to {BROKER}...")

try:
    while True:
        for dev in devices:
            dev_eui = dev["dev_eui"]
            app_id = dev["app_id"]
            
            # ChirpStack v4 Uplink Topic
            topic = f"application/{app_id}/device/{dev_eui}/event/up"
            
            # Simulated Payload
            temperature = round(20 + random.random() * 10, 2)
            humidity = round(40 + random.random() * 30, 2)
            
            payload = {
                "deduplicationId": "uuid-1234",
                "time": datetime.now().isoformat(),
                "deviceInfo": {
                    "tenantId": "tenant-1",
                    "tenantName": "ChirpStack",
                    "applicationId": app_id,
                    "applicationName": "MyApplication",
                    "deviceProfileId": "profile-1",
                    "deviceProfileName": "LoRa-Sensor",
                    "deviceName": f"LoRa-Device-{dev_eui[-4:]}",
                    "devEui": dev_eui,
                },
                "devAddr": "01020304",
                "dr": 5,
                "fCnt": 10,
                "fPort": 1,
                "confirmed": False,
                "data": "base64encodedstring==", # Raw data (not used if object is present)
                "object": {
                    "temperature": temperature,
                    "humidity": humidity,
                    "battery": 3.6
                },
                "rxInfo": [
                    {
                        "gatewayId": "gateway-1",
                        "rssi": -random.randint(40, 100),
                        "snr": random.randint(5, 15),
                        "context": "..."
                    }
                ],
                "txInfo": {
                    "frequency": 868100000,
                    "modulation": {
                        "lora": {
                            "bandwidth": 125000,
                            "spreadingFactor": 7,
                            "codeRate": "CR_4_5"
                        }
                    }
                }
            }
            
            client.publish(topic, json.dumps(payload))
            print(f"Published LoRa uplink for {dev_eui}: Temp={temperature}C")
            
        time.sleep(5)
        
except KeyboardInterrupt:
    print("Stopping...")
    client.loop_stop()
    client.disconnect()
