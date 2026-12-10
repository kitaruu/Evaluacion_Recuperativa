
# -*- coding: utf-8 -*-
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, when, trim, lower
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, LongType
)

spark = (SparkSession.builder
    .master("local[1]")
    .appName("Recuperativa4_ADSB_Streaming")
    .getOrCreate())

spark.sparkContext.setLogLevel("ERROR")

esquema = StructType([
    StructField("hex", StringType()),
    StructField("flight", StringType()),
    StructField("alt_baro", StringType()),
    StructField("gs", DoubleType()),
    StructField("lat", DoubleType()),
    StructField("lon", DoubleType()),
    StructField("now", LongType())
])

entrada = (spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "aeronaves_scl_c4")
    .option("startingOffsets", "earliest")
    .load())

datos = (entrada
    .select(from_json(col("value").cast("string"), esquema).alias("a"))
    .select("a.*"))

datos = datos.withColumn(
    "altitud_ft", col("alt_baro").cast("double")
)

datos = datos.withColumn(
    "velocidad_nudos", col("gs").cast("double")
)

datos = datos.withColumn(
    "rango_altitud",
    when(lower(trim(col("alt_baro"))) == "ground", "en_tierra")
    .when((col("altitud_ft") >= 0) & (col("altitud_ft") < 10000), "baja")
    .when((col("altitud_ft") >= 10000) & (col("altitud_ft") < 25000), "media")
    .when(col("altitud_ft") >= 25000, "alta")
)

consulta = (datos.writeStream
    .format("json")
    .outputMode("append")
    .option("path", "/tmp/recuperativa_c4/eventos")
    .option("checkpointLocation", "/tmp/recuperativa_c4/checkpoint")
    .start())

try:
    consulta.processAllAvailable()
    print("STREAMING COMPLETADO")
finally:
    consulta.stop()
    spark.stop()

