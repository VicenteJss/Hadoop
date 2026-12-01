# Evaluación Final Práctica - Apache Kafka y Spark Structured Streaming

* **Estudiante:** Vicente Jesús Liapiz Ávila (`VicenteJss`)
* **Asignatura:** Big Data — INACAP
* **Fuente de datos:** Citybikes GBFS (`https://api.citybik.es/gbfs/2/bicing/station_status.json`)
* **Dashboard Looker Studio (acceso público):** https://datastudio.google.com/reporting/4e246dec-805a-4870-ab32-29796e88502e

## Resumen del corte analítico (`resultados/indicadores.json`)
* **Fecha y hora del cálculo:** `2026-12-01 18:44:01 UTC`
* **Estaciones únicas analizadas:** `547` (de `1.641` registros ingeridos en 3 ciclos periódicos)
* **Total de bicicletas disponibles:** `4.126`
* **Total de espacios libres:** `9.407`
* **Porcentaje de ocupación:** `30.49%`

## Estructura del proyecto
* `productor_citybikes.py`: Consulta periódicamente la API REST de Bicing Barcelona y publica cada estación como un mensaje JSON independiente en el tópico Kafka `bicing_barcelona` (3 particiones, factor de replicación 1) utilizando `station_id` como clave.
* `procesamiento_spark.py`: Ingesta los eventos desde Kafka mediante Spark Structured Streaming con esquema explícito y checkpoint (`/tmp/checkpoint_bicing_vicente`), conserva únicamente la observación más reciente (`last_reported`) por `station_id`, calcula los indicadores y exporta el resultado JSON.
* `resultados/indicadores.json`: Archivo JSON generado por Spark con los indicadores consolidados.
* `evidencias/`: Capturas de verificación en ejecución de Kafka (`kafka.png`) y Spark (`spark.png`).

## Instrucciones de ejecución
1. Crear el tópico `bicing_barcelona` con 3 particiones y factor de replicación 1.
2. Iniciar la captura streaming en Spark: `spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 procesamiento_spark.py stream`
3. Ejecutar el productor periódico en Python: `python productor_citybikes.py`
4. Detener el streaming (`Ctrl+C`) y ejecutar la consolidación batch: `spark-submit procesamiento_spark.py batch`
