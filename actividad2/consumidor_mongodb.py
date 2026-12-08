"""Actividad 2 - Consumidor de alertas críticas.

Lee exclusivamente de 'alertas-criticas' e inserta cada mensaje en MongoDB
(base 'iot', colección 'alertas_temperatura').
"""
import json
import os

from kafka import KafkaConsumer
from pymongo import MongoClient

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017/")
TOPIC = "alertas-criticas"

coleccion = MongoClient(MONGO_URI)["iot"]["alertas_temperatura"]

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=[BOOTSTRAP],
    group_id="grupo-mongodb",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

print(f"Guardando en MongoDB todo lo que llegue a '{TOPIC}'...")
try:
    for mensaje in consumer:
        dato = mensaje.value
        coleccion.insert_one(dato.copy())
        print(f"Insertado en alertas_temperatura: {dato}")
except KeyboardInterrupt:
    print("\nConsumidor detenido.")
finally:
    consumer.close()
