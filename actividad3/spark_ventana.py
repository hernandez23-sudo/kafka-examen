"""Actividad 3 - Script B: temperatura media por sensor en ventanas deslizantes.

Ventana de 30 segundos que se desliza cada 10 segundos, usando el timestamp
del mensaje como tiempo del evento y un watermark de 30 segundos.
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, from_json, round as sround, to_timestamp, window
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka-broker-1:29092")

spark = (SparkSession.builder
         .appName("VentanaTemperatura")
         .config("spark.sql.session.timeZone", "America/Mexico_City")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

esquema = StructType([
    StructField("sensor_id", StringType()),
    StructField("temperatura", DoubleType()),
    StructField("timestamp", StringType()),
])

alertas = (spark.readStream
           .format("kafka")
           .option("kafka.bootstrap.servers", BOOTSTRAP)
           .option("subscribe", "alertas-criticas")
           .option("startingOffsets", "latest")
           .load()
           .select(from_json(col("value").cast("string"), esquema).alias("d"))
           .select("d.*")
           .withColumn("event_time", to_timestamp(col("timestamp"))))

media = (alertas
         .withWatermark("event_time", "30 seconds")
         .groupBy(window(col("event_time"), "30 seconds", "10 seconds"), col("sensor_id"))
         .agg(sround(avg("temperatura"), 2).alias("temp_media")))

query = (media.writeStream
         .outputMode("update")
         .format("console")
         .option("truncate", "false")
         .trigger(processingTime="10 seconds")
         .start())

query.awaitTermination()
