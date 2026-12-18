import json
from datetime import datetime, timezone
from kafka import KafkaConsumer, KafkaProducer

consumer = KafkaConsumer(
    "gps-processed",
    bootstrap_servers="localhost:9092",
    group_id="consumer2-anomaly-group",
    auto_offset_reset="earliest",
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
)

alert_producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)


def detect_anomalies(data: dict) -> list[str]:
    anomalies = []

    speed = data.get("speed")
    if isinstance(speed, (int, float)) and speed > 80:
        anomalies.append(f"OVER_SPEED:{speed}")

    battery = data.get("battery")
    if isinstance(battery, (int, float)) and (battery > 100 or battery < 15):
        anomalies.append(f"BATTERY_ANOMALY:{battery}")

    temp = data.get("temp")
    if isinstance(temp, (int, float)) and temp > 55:
        anomalies.append(f"HIGH_TEMP:{temp}")

    gps = data.get("gps") or {}
    lat = gps.get("lat")
    lon = gps.get("long")
    if isinstance(lat, (int, float)) and isinstance(lon, (int, float)):
        # النطاق الطبيعي المحدد في producer.py: lat [63.72, 63.94], lon [10.09, 10.35]
        if not (63.72 <= lat <= 63.94 and 10.09 <= lon <= 10.35):
            anomalies.append(f"GPS_OUT_OF_ZONE:({lat},{lon})")

    return anomalies


try:
    print("[Consumer 2] Surveillance des anomalies sur 'gps-processed'...")
    for msg in consumer:
        data = msg.value
        anomalies = detect_anomalies(data)

        if anomalies:
            alert_payload = {
                "vehicleId": data.get("vehicleId"),
                "timestamp": data.get("timestamp"),
                "detected_at": datetime.now(timezone.utc).isoformat(),
                "anomalies": anomalies,
                "raw": data,
            }
            print(f"[Consumer 2 - ALERTE] {data.get('vehicleId')} -> {', '.join(anomalies)}")
            alert_producer.send(
                "gps-alerts",
                key=str(data.get("vehicleId", "")).encode("utf-8"),
                value=alert_payload,
            )
            alert_producer.flush()
        else:
            print(f"[Consumer 2 - OK] {data.get('vehicleId')} RAS")
except KeyboardInterrupt:
    print("\n[Consumer 2] Arrêté.")
finally:
    consumer.close()
    alert_producer.close()
    alert_producer.close()