"""E1 - carga de trabalho em pandas (roda em subprocesso; uma falha de memória não derruba o notebook).

Uso: python3 carga_pandas.py <pasta_parquet>
Imprime JSON com tempo_s, linhas e memoria_mb.
"""
import json
import sys
import time

import pandas as pd
import psutil

inicio = time.perf_counter()
df = pd.read_parquet(sys.argv[1], columns=["satelite", "ano", "uf_sigla", "frp"])
r = (df[df["satelite"] == "AQUA_M-T"]
     .groupby(["ano", "uf_sigla"])
     .agg(deteccoes=("frp", "size"), frp_medio=("frp", "mean")))
tempo = time.perf_counter() - inicio
print(json.dumps({"tempo_s": tempo, "linhas": len(r),
                  "memoria_mb": psutil.Process().memory_info().rss / 1024**2}))
