"""Actividad 3 - Script A: conteo de alertas por sensor en tiempo real.

Lee del topic 'alertas-criticas' con Spark Structured Streaming y muestra en
consola, cada 5 segundos, cuántas alertas lleva cada sensor.
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka-broker-1:29092")

spark = SparkSession.builder.appName("ConteoAlertas").getOrCreate()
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
           .option("startingOffsets", "earliest")
           .load()
           .select(from_json(col("value").cast("string"), esquema).alias("d"))
           .select("d.*"))

conteo = alertas.groupBy("sensor_id").count().orderBy("sensor_id")

query = (conteo.writeStream
         .outputMode("complete")
         .format("console")
         .option("truncate", "false")
         .trigger(processingTime="5 seconds")
         .start())

query.awaitTermination()
