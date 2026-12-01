import os
import sys
from datetime import datetime
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (
    col, from_json, row_number, count, sum as sum_, round as round_, lit
)
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType

BROKER = os.getenv("KAFKA_BOOTSTRAP_SPARK", "kafka:9092")
TOPICO = os.getenv("KAFKA_TOPIC", "bicing_barcelona")
RUTA_CAPTURA = "/tmp/bicing_eventos_vicente"
RUTA_CHECKPOINT = "/tmp/checkpoint_bicing_vicente"
RUTA_SALIDA_JSON = "/tmp/bicing_indicadores_vicente"


def crear_sesion(nombre_app):
    spark = (
        SparkSession.builder
        .master("local[1]")
        .appName(nombre_app)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def ejecutar_streaming():
    spark = crear_sesion("Bicing_Barcelona_Streaming")

    esquema = StructType([
        StructField("station_id", StringType(), True),
        StructField("num_bikes_available", IntegerType(), True),
        StructField("num_docks_available", IntegerType(), True),
        StructField("last_reported", LongType(), True)
    ])

    entrada = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", BROKER)
        .option("subscribe", TOPICO)
        .option("startingOffsets", "earliest")
        .load()
    )

    estaciones = (
        entrada
        .select(
            from_json(col("value").cast("string"), esquema).alias("data"),
            col("timestamp").alias("kafka_ts")
        )
        .select("data.*", "kafka_ts")
        .filter(col("station_id").isNotNull())
    )

    consulta = (
        estaciones.writeStream
        .format("json")
        .outputMode("append")
        .option("path", RUTA_CAPTURA)
        .option("checkpointLocation", RUTA_CHECKPOINT)
        .start()
    )

    print("Spark Structured Streaming activo leyendo desde Kafka... (Presiona Ctrl+C tras completar los ciclos)")
    try:
        consulta.awaitTermination()
    finally:
        if consulta.isActive:
            consulta.stop()
        spark.stop()


def ejecutar_batch():
    spark = crear_sesion("Bicing_Barcelona_Indicadores_Batch")

    registros = spark.read.json(RUTA_CAPTURA).filter(col("station_id").isNotNull())

    ventana = Window.partitionBy("station_id").orderBy(
        col("last_reported").desc(),
        col("kafka_ts").desc()
    )

    estaciones_recientes = (
        registros
        .withColumn("rn", row_number().over(ventana))
        .filter(col("rn") == 1)
        .drop("rn")
    )

    fecha_calculo = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S UTC")

    indicadores = (
        estaciones_recientes
        .agg(
            count("station_id").alias("cantidad_estaciones"),
            sum_("num_bikes_available").alias("total_bicicletas_disponibles"),
            sum_("num_docks_available").alias("total_espacios_libres")
        )
        .withColumn("fecha_calculo", lit(fecha_calculo))
        .withColumn(
            "porcentaje_ocupacion",
            round_(
                (col("total_bicicletas_disponibles") /
                 (col("total_bicicletas_disponibles") + col("total_espacios_libres"))) * 100.0,
                2
            )
        )
        .select(
            "fecha_calculo",
            "cantidad_estaciones",
            "total_bicicletas_disponibles",
            "total_espacios_libres",
            "porcentaje_ocupacion"
        )
    )

    print("=== RESUMEN DE DEDUPLICACION ===")
    print("Total registros capturados en streaming:", registros.count())
    print("Estaciones unicas analizadas (ultima observacion):", estaciones_recientes.count())
    print("\n=== INDICADORES BICING BARCELONA ===")
    indicadores.show(truncate=False)

    (
        indicadores
        .coalesce(1)
        .write
        .mode("overwrite")
        .json(RUTA_SALIDA_JSON)
    )
    spark.stop()


if __name__ == "__main__":
    modo = sys.argv[1] if len(sys.argv) > 1 else "stream"
    if modo == "batch":
        ejecutar_batch()
    else:
        ejecutar_streaming()
