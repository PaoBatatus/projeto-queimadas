"""E1 - mesma carga em PySpark no modo local (um só processo, 4 núcleos), em subprocesso.

Uso: python3 carga_spark_local.py <pasta_parquet>
O tempo medido começa depois de criar a sessão (sem contar a partida da JVM).
"""
import json
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (SparkSession.builder.master("local[4]").appName("E1_spark_local")
         .config("spark.driver.memory", "1500m")
         .config("spark.sql.shuffle.partitions", "8")
         .config("spark.ui.enabled", "false")
         .config("spark.eventLog.enabled", "false")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

inicio = time.perf_counter()
r = (spark.read.parquet(f"file://{sys.argv[1]}")
     .where(F.col("satelite") == "AQUA_M-T")
     .groupBy("ano", "uf_sigla")
     .agg(F.count(F.lit(1)).alias("deteccoes"), F.avg("frp").alias("frp_medio"))
     .collect())
tempo = time.perf_counter() - inicio
print(json.dumps({"tempo_s": tempo, "linhas": len(r), "memoria_mb": None}))
spark.stop()
