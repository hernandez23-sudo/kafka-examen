"""Actividad 1 - Consumidor IoT con enriquecimiento de datos en vuelo.

Lee del topic 'telemetria-iot', añade los metadatos del sensor (ubicación y
responsable) y el momento de recepción, y guarda el documento en MongoDB
(base 'iot', colección 'telemetria_enriquecida').
"""
import json
import os
from datetime import datetime

from kafka import KafkaConsumer
from pymongo import MongoClient

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017/")
TOPIC = "telemetria-iot"

# Tabla de metadatos de cada sensor (vive "en otro sistema")
sensores_info = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"},
}

coleccion = MongoClient(MONGO_URI)["iot"]["telemetria_enriquecida"]

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=[BOOTSTRAP],
    group_id="grupo-enriquecimiento",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

print(f"Consumidor IoT escuchando '{TOPIC}' y guardando en MongoDB...")
try:
    for mensaje in consumer:
        dato = mensaje.value
        info = sensores_info.get(dato["sensor_id"],
                                 {"ubicacion": "Desconocida", "responsable": "Sin asignar"})
        documento = {
            "sensor_id": dato["sensor_id"],
            "temperatura": dato["temperatura"],
            "ubicacion": info["ubicacion"],
            "responsable": info["responsable"],
            "timestamp": datetime.now().isoformat(timespec="seconds"),
        }
        coleccion.insert_one(documento.copy())
        print(f"Guardado: {documento}")
except KeyboardInterrupt:
    print("\nConsumidor detenido.")
finally:
    consumer.close()
