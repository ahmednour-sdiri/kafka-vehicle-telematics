import json
import random
import time
from datetime import datetime, timezone
from kafka import KafkaProducer


def generer_msg(msg_type):
    if msg_type == "gps":
        r = random.random()
        if r < 0.7:
            lat = random.uniform(63.72, 63.94)
            lon = random.uniform(10.09, 10.35)
        else:
            lat = random.uniform(63.00, 63.94)
            lon = random.uniform(10.36, 10.50)
        return {"lat": round(lat, 6), "long": round(lon, 6)}

    if msg_type == "speed":
        r = random.random()
        if r < 0.8:
            return round(random.uniform(0, 80), 1)
        return round(random.uniform(80, 140), 1)

    if msg_type == "battery":
        r = random.random()
        if r < 0.7:
            return round(random.uniform(85, 95), 1)
        return round(random.uniform(100, 130), 1)

    if msg_type == "temp":
        return round(random.uniform(20, 65), 1)

    return None


producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

try:
    while True:
        payload = {
            "vehicleId": "V001",
            "gps": generer_msg("gps"),
            "speed": generer_msg("speed"),
            "battery": generer_msg("battery"),
            "temp": generer_msg("temp"),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        producer.send("gps", value=payload)
        print("Sent:", payload)
        time.sleep(1)
except KeyboardInterrupt:
    print("le producer arrêté")
finally:
    producer.flush()
    producer.close()

    
    