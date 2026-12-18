import json
from datetime import datetime,timezone
from kafka import KafkaConsumer,KafkaProducer
consumer=KafkaConsumer(
    "gps",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    value_deserializer=lambda v:json.loads(v.decode("utf-8")),)
producer=KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v:json.dumps(v).encode("utf-8"),
    )
try:
    print("[Consumer1] En attente des messages sur 'gps'...")
    for msg in consumer:
        data=msg.value
        print(f"[Consumer1] Vehicle={data.get('vehicleId')}|"
              f"GPS={data.get('gps')}|Speed={data.get('speed')}|"
              f"Battery={data.get('battery')} | Temp={data.get('temp')}")
        enriched={
            **data,
            "forwarded_by":"consumer1",
            "forwarded_at":datetime.now(timezone.utc).isoformat(),}
        producer.send("gps-processed",key=str(data.get("vehicleId","")).encode("utf-8"),value=enriched)
        producer.flush()
except keyboardInterrupt:
    print("\n[Consumer 1] Arréte.")
finally:
    consumer.close()
    producer.close()