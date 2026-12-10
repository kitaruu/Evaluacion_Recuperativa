
# -*- coding: utf-8 -*-
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, avg, when, lower, trim, isnan
)

spark = (SparkSession.builder
    .master("local[1]")
    .appName("Recuperativa4_Indicadores")
    .getOrCreate())

spark.sparkContext.setLogLevel("ERROR")

origen = "/tmp/recuperativa_c4/eventos"
destino = "/tmp/recuperativa_c4/indicadores"

datos = spark.read.json(origen)

print("=== ESTRUCTURA ===")
datos.printSchema()
print("Total observaciones:", datos.count())

datos = (datos
    .withColumn("altitud_ft", col("alt_baro").cast("double"))
    .withColumn("velocidad_nudos", col("gs").cast("double")))

tierra = lower(trim(col("alt_baro"))) == "ground"

altitud_valida = (
    col("altitud_ft").isNotNull() &
    (~isnan("altitud_ft")) &
    (col("altitud_ft") >= 0) &
    (col("altitud_ft") < float("inf"))
)

velocidad_valida = (
    col("velocidad_nudos").isNotNull() &
    (~isnan("velocidad_nudos")) &
    (col("velocidad_nudos") >= 0) &
    (col("velocidad_nudos") < float("inf"))
)

datos = datos.withColumn(
    "rango_altitud",
    when(tierra, "en_tierra")
    .when(altitud_valida & (col("altitud_ft") < 10000), "baja")
    .when(altitud_valida & (col("altitud_ft") < 25000), "media")
    .when(altitud_valida, "alta")
)

# I1: cantidad de observaciones por rango de altitud
i1 = (datos
    .filter(col("rango_altitud").isNotNull())
    .groupBy("rango_altitud")
    .agg(count("*").alias("cantidad_observaciones"))
    .orderBy("rango_altitud"))

print("=== I1: OBSERVACIONES POR ALTITUD ===")
i1.show(truncate=False)

# I2: velocidad promedio por rango, excluyendo tierra
i2 = (datos
    .filter(altitud_valida & velocidad_valida)
    .groupBy("rango_altitud")
    .agg(
        count("*").alias("observaciones_velocidad"),
        avg("velocidad_nudos").alias("velocidad_promedio_nudos")
    )
    .orderBy("rango_altitud"))

print("=== I2: VELOCIDAD PROMEDIO ===")
i2.show(truncate=False)

print("Total I1:", i1.agg(
    {"cantidad_observaciones": "sum"}
).first()[0])

i1.coalesce(1).write.mode("overwrite").option(
    "header", "true"
).csv(destino + "/i1_csv")

i2.coalesce(1).write.mode("overwrite").option(
    "header", "true"
).csv(destino + "/i2_csv")

print("INDICADORES EXPORTADOS")
spark.stop()

