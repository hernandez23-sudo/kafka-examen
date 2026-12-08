"""Actividad 2 - Productor de telemetría bruta.

Cada segundo envía al topic 'telemetria-bruta' un JSON con sensor_id,
temperatura (15-38 ºC) y timestamp.
"""
import json
import os
import random
import time
from datetime import datetime

from kafka import KafkaProducer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = "telemetria-bruta"
SENSORES = ["S-01", "S-02", "S-03", "S-04"]

producer = KafkaProducer(
    bootstrap_servers=[BOOTSTRAP],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8"),
)

print(f"Sensor enviando a '{TOPIC}' cada segundo (Ctrl+C para parar)...")
try:
    while True:
        mensaje = {
            "sensor_id": random.choice(SENSORES),
            "temperatura": round(random.uniform(15, 38), 1),
            "timestamp": datetime.now().isoformat(timespec="seconds"),
        }
        producer.send(TOPIC, key=mensaje["sensor_id"], value=mensaje)
        print(f"Enviado: {mensaje}")
        time.sleep(1)
except KeyboardInterrupt:
    print("\nProductor detenido.")
finally:
    producer.flush()
    producer.close()
