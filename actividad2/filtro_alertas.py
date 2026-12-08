"""Actividad 2 - Filtro de alertas (consumidor y productor a la vez).

Lee de 'telemetria-bruta'. Si la temperatura supera 30 ºC, re-publica el mensaje
en 'alertas-criticas'; si no, lo descarta.
"""
import json
import os

from kafka import KafkaConsumer, KafkaProducer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_ENTRADA = "telemetria-bruta"
TOPIC_SALIDA = "alertas-criticas"
UMBRAL = 30

consumer = KafkaConsumer(
    TOPIC_ENTRADA,
    bootstrap_servers=[BOOTSTRAP],
    group_id="grupo-filtro",
    auto_offset_reset="latest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)
producer = KafkaProducer(
    bootstrap_servers=[BOOTSTRAP],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    key_serializer=lambda k: k.encode("utf-8"),
)

print(f"Filtro activo: '{TOPIC_ENTRADA}' -> '{TOPIC_SALIDA}' (solo temperatura > {UMBRAL} ºC)")
try:
    for mensaje in consumer:
        dato = mensaje.value
        if dato["temperatura"] > UMBRAL:
            producer.send(TOPIC_SALIDA, key=dato["sensor_id"], value=dato)
            print(f"ALERTA reenviada: {dato}")
        else:
            print(f"Descartado ({dato['temperatura']} ºC): {dato['sensor_id']}")
except KeyboardInterrupt:
    print("\nFiltro detenido.")
finally:
    producer.flush()
    producer.close()
    consumer.close()
