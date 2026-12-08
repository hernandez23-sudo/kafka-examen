# Guía de ejecución

Requisitos: **Docker Desktop** abierto y **Python 3** instalado. Todos los comandos se escriben en una terminal (PowerShell) **dentro de la carpeta del proyecto**.

## 0. Preparar (una sola vez)
```bash
docker compose up -d
pip install -r requirements.txt
```
Espera unos 20 segundos a que Kafka arranque y crea los topics:
```bash
docker exec kafka-broker-1 kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic telemetria-iot
docker exec kafka-broker-1 kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic telemetria-bruta --partitions 3
docker exec kafka-broker-1 kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic alertas-criticas --partitions 3
docker exec kafka-broker-1 kafka-topics --bootstrap-server localhost:9092 --list
```

## Actividad 1 (2 terminales)
| Terminal | Comando |
| --- | --- |
| 1 | `python actividad1/consumidor_iot.py` |
| 2 | `python actividad1/productor_iot.py` |

Déjalos ~30 segundos (al menos 10 documentos) y para ambos con **Ctrl + C**.
**Captura:** abre http://localhost:8081 → base `iot` → colección `telemetria_enriquecida`, o corre `python verificar_mongo.py`.

## Actividad 2 (3 terminales)
| Terminal | Comando |
| --- | --- |
| 1 | `python actividad2/consumidor_mongodb.py` |
| 2 | `python actividad2/filtro_alertas.py` |
| 3 | `python actividad2/productor_sensor.py` |

Déjalos ~1 minuto. **Captura:** `python verificar_mongo.py`, la parte "ACTIVIDAD 2" debe decir *Documentos con temperatura <= 30 ºC: 0*. También puedes mostrar http://localhost:8081 → `alertas_temperatura`.

## Actividad 3 (con la Actividad 2 corriendo)
Deja corriendo `productor_sensor.py` y `filtro_alertas.py`. En dos terminales nuevas:
```bash
# Terminal 4 - conteo por sensor (cada 5 s)
docker exec -it spark /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 /app/spark_conteo.py

# Terminal 5 - media por ventana deslizante (cada 10 s)
docker exec -it spark /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 /app/spark_ventana.py
```
La primera vez descarga el conector de Kafka (tarda 1-2 min). **Captura:** las tablas `Batch: N` que van saliendo en cada terminal.

## Apagar todo
**Ctrl + C** en cada terminal y después:
```bash
docker compose down        # agrega -v para borrar también los datos guardados
```
