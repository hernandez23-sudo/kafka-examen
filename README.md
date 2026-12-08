# Examen final – Apache Kafka + MongoDB + Spark Structured Streaming

**Alumna:** Danae Zea García · **Materia:** Manejo Masivo de Datos · **Docente:** Jose Javier Moya Moya

Pipelines de datos en tiempo real con Kafka (modo KRaft), MongoDB y Spark Structured Streaming, todo levantado con Docker Compose.

## Servicios (`docker-compose.yml`)
| Servicio | Puerto | Uso |
| --- | --- | --- |
| `kafka-broker-1` | 9092 | Broker de Kafka (KRaft, sin Zookeeper) |
| `mongodb` | 27017 | Base de datos `iot` |
| `mongo-express` | 8081 | Interfaz web para ver las colecciones |
| `spark` | 4040 | Contenedor con Spark 3.5.1 para la Actividad 3 |

## Scripts
### Actividad 1 – Enriquecimiento de datos en vuelo
- `actividad1/productor_iot.py`: cada 2 s envía al topic `telemetria-iot` un JSON mínimo (`sensor_id` de S-01 a S-04 y `temperatura` entre 15 y 38 ºC).
- `actividad1/consumidor_iot.py`: lee `telemetria-iot`, añade `ubicacion` y `responsable` desde un diccionario de metadatos y el `timestamp` de recepción, y guarda el documento en `iot.telemetria_enriquecida`.

### Actividad 2 – Pipeline de dos topics
- `actividad2/productor_sensor.py`: cada segundo envía `sensor_id`, `temperatura` y `timestamp` al topic `telemetria-bruta`.
- `actividad2/filtro_alertas.py`: consumidor y productor a la vez; lee `telemetria-bruta` y solo re-publica en `alertas-criticas` los mensajes con temperatura > 30 ºC.
- `actividad2/consumidor_mongodb.py`: lee solo `alertas-criticas` e inserta cada alerta en `iot.alertas_temperatura`.

### Actividad 3 – Análisis con Spark Structured Streaming
- `actividad3/spark_conteo.py`: lee `alertas-criticas` y muestra en consola, cada 5 s, el número de alertas por sensor (`groupBy("sensor_id").count()`, modo `complete`).
- `actividad3/spark_ventana.py`: temperatura media por sensor con ventana deslizante de 30 s que avanza cada 10 s, usando el `timestamp` del mensaje como tiempo del evento, watermark de 30 s y modo `update`.

### Otros
- `verificar_mongo.py`: imprime el contenido de las dos colecciones (y comprueba que en `alertas_temperatura` no hay temperaturas ≤ 30 ºC).

En todos los productores se usa el `sensor_id` como **key**, para que los mensajes de un mismo sensor vayan siempre a la misma partición y conserven su orden.

## Cómo ejecutarlo
Ver [GUIA_EJECUCION.md](GUIA_EJECUCION.md).
