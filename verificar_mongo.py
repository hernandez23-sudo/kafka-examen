"""Muestra el contenido de las colecciones de MongoDB para las capturas de la entrega."""
import os

from pymongo import MongoClient

db = MongoClient(os.getenv("MONGO_URI", "mongodb://localhost:27017/"))["iot"]

print("=" * 70)
print("ACTIVIDAD 1 - iot.telemetria_enriquecida")
print("=" * 70)
col1 = db["telemetria_enriquecida"]
print("Total de documentos:", col1.count_documents({}))
for doc in col1.find({}, {"_id": 0}).sort("timestamp", -1).limit(12):
    print(doc)

print()
print("=" * 70)
print("ACTIVIDAD 2 - iot.alertas_temperatura")
print("=" * 70)
col2 = db["alertas_temperatura"]
total = col2.count_documents({})
menores = col2.count_documents({"temperatura": {"$lte": 30}})
minima = next(col2.find({}, {"_id": 0, "temperatura": 1}).sort("temperatura", 1).limit(1), {})
print("Total de documentos:", total)
print("Documentos con temperatura <= 30 ºC:", menores)
print("Temperatura mínima guardada:", minima.get("temperatura"))
for doc in col2.find({}, {"_id": 0}).sort("temperatura", 1).limit(10):
    print(doc)
