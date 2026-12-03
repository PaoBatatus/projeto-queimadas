"""Registro de execuções em benchmarks/resultados.csv (uma linha por execução).

Protocolo: cada configuração roda `repeticoes` vezes (padrão 6); a primeira é a
execução fria (observacao="aquecimento") e fica fora da mediana. Mede tempo com
time.perf_counter, memória do driver com psutil e, no Spark, tarefas e shuffle pela
API REST da Spark UI (diferença antes/depois da execução).
"""

import csv
import json
import time
import urllib.request
from datetime import datetime
from pathlib import Path

import psutil

ARQUIVO = Path(__file__).resolve().parent / "resultados.csv"
COLUNAS = ["experimento", "tecnologia", "formato", "fracao_dados", "executores", "repeticao",
           "tempo_s", "consulta", "memoria_mb", "shuffle_mb", "tarefas", "linhas_resultado",
           "latencia_rede_ms", "tempo_servidor_ms", "observacao", "data_hora"]


def registrar(linha: dict, arquivo: Path = ARQUIVO) -> None:
    novo = not arquivo.exists()
    with arquivo.open("a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=COLUNAS)
        if novo:
            w.writeheader()
        linha = {**linha, "data_hora": datetime.now().isoformat(timespec="seconds")}
        w.writerow({c: linha.get(c, "") for c in COLUNAS})


def _metricas_spark(spark) -> tuple[int, int]:
    """Soma de bytes de shuffle escritos e de tarefas concluídas na aplicação até agora."""
    try:
        sc = spark.sparkContext
        url = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/stages?status=complete"
        estagios = json.load(urllib.request.urlopen(url, timeout=10))
        shuffle = sum(e.get("shuffleWriteBytes", 0) for e in estagios)
        tarefas = sum(e.get("numCompleteTasks", 0) for e in estagios)
        return shuffle, tarefas
    except Exception:
        return 0, 0


def medir(funcao, experimento: str, tecnologia: str, formato: str, repeticoes: int = 6,
          spark=None, limpar_cache: bool = True, **extra) -> list[float]:
    """Executa `funcao` várias vezes e registra cada execução. Devolve os tempos.

    `funcao` deve terminar com uma AÇÃO do Spark (count, write), senão nada executa.
    Se a função devolver um número, ele é gravado em linhas_resultado.
    """
    tempos = []
    obs_base = extra.pop("observacao", "")
    for i in range(1, repeticoes + 1):
        if spark is not None and limpar_cache:
            spark.catalog.clearCache()
        antes = _metricas_spark(spark) if spark is not None else (0, 0)
        inicio = time.perf_counter()
        try:
            resultado = funcao()
            tempo = time.perf_counter() - inicio
            obs = "aquecimento" if i == 1 else obs_base
        except MemoryError:
            resultado, tempo, obs = None, "falha_memoria", "falha_memoria"
        except Exception as erro:  # registra a falha como resultado (protocolo)
            resultado, tempo, obs = None, "falha", f"falha: {type(erro).__name__}"
        depois = _metricas_spark(spark) if spark is not None else (0, 0)
        registrar({
            "experimento": experimento, "tecnologia": tecnologia, "formato": formato,
            "repeticao": i, "tempo_s": round(tempo, 3) if isinstance(tempo, float) else tempo,
            "memoria_mb": round(psutil.Process().memory_info().rss / 1024**2, 1),
            "shuffle_mb": round((depois[0] - antes[0]) / 1024**2, 2) if spark is not None else "",
            "tarefas": (depois[1] - antes[1]) if spark is not None else "",
            "linhas_resultado": resultado if isinstance(resultado, int) else "",
            "observacao": obs, **extra,
        })
        print(f"{experimento} | {tecnologia} | {formato} | rep {i}: "
              f"{tempo if isinstance(tempo, str) else f'{tempo:.2f} s'} {obs}")
        if isinstance(tempo, float):
            tempos.append(tempo)
    return tempos


def resumo(arquivo: Path = ARQUIVO):
    """Mediana e desvio-padrão por configuração, sem a execução de aquecimento."""
    import pandas as pd
    df = pd.read_csv(arquivo)
    df = df[(df["observacao"] != "aquecimento") & pd.to_numeric(df["tempo_s"], errors="coerce").notna()]
    df["tempo_s"] = df["tempo_s"].astype(float)
    chaves = ["experimento", "tecnologia", "formato", "fracao_dados", "executores", "consulta"]
    chaves = [c for c in chaves if c in df.columns]
    return (df.groupby(chaves, dropna=False)["tempo_s"]
              .agg(execucoes="count", mediana="median", desvio="std").round(3).reset_index())
