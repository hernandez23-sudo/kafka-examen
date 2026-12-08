"""Actividad 1 - Productor IoT.

Simula 4 sensores (S-01 a S-04) de un invernadero. Cada 2 segundos envía al
topic 'telemetria-iot' un mensaje mínimo: solo el ID del sensor y la temperatura.
"""
import json
import os
import random
import time

from kafka import KafkaProducer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = "telemetria-iot"
SENSORES = ["S-01", "S-02", "S-03", "S-04"]

producer = KafkaProducer(
    bootstrap_servers=[BOOTSTRAP],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8"),
)

print(f"Productor IoT enviando a '{TOPIC}' cada 2 s (Ctrl+C para parar)...")
try:
    while True:
        mensaje = {
            "sensor_id": random.choice(SENSORES),
            "temperatura": round(random.uniform(15, 38), 1),
        }
        # La key = sensor_id: los mensajes de un mismo sensor van a la misma partición (orden)
        producer.send(TOPIC, key=mensaje["sensor_id"], value=mensaje)
        print(f"Enviado: {mensaje}")
        time.sleep(2)
except KeyboardInterrupt:
    print("\nProductor detenido.")
finally:
    producer.flush()
    producer.close()
