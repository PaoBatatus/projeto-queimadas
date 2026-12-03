"""Funções de apoio para o Supabase (PostgreSQL) e o MongoDB Atlas.

Usado por notebooks/04_supabase_mongodb.ipynb e pelo painel (app/).
As credenciais vêm do arquivo .env (nunca versionado).
"""

import io
import os
import re
import statistics
import time
from urllib.parse import quote, urlsplit, urlunsplit

import numpy as np
import pandas as pd


# ---------------------------------------------------------------------------
# Credenciais
# ---------------------------------------------------------------------------
def carregar_env(caminho: str = "/workspace/.env", obrigatorias=("SUPABASE_DB_URL", "MONGODB_URI")) -> dict:
    from dotenv import load_dotenv
    load_dotenv(caminho, override=True)
    faltando = [k for k in obrigatorias if not os.getenv(k)]
    if faltando:
        raise RuntimeError(f"Variáveis ausentes no .env: {', '.join(faltando)}")
    return {k: os.getenv(k) for k in os.environ if k.startswith(("SUPABASE", "MONGODB", "PAINEL"))}


def url_com_usuario(url: str, usuario: str, senha: str) -> str:
    """Troca usuário e senha de uma URL postgresql:// (mantém host, porta e banco).

    No pooler do Supabase o usuário vem como 'postgres.<id-do-projeto>'; o sufixo é mantido.
    """
    partes = urlsplit(url)
    usuario_atual = partes.username or ""
    sufixo = usuario_atual.split(".", 1)[1] if "." in usuario_atual else ""
    novo_usuario = f"{usuario}.{sufixo}" if sufixo else usuario
    host = partes.hostname + (f":{partes.port}" if partes.port else "")
    netloc = f"{quote(novo_usuario)}:{quote(senha)}@{host}"
    return urlunsplit((partes.scheme, netloc, partes.path, partes.query, partes.fragment))


# ---------------------------------------------------------------------------
# PostgreSQL / Supabase
# ---------------------------------------------------------------------------
def conectar_pg(url: str):
    import psycopg
    # prepare_threshold=None: o pooler do Supabase não aceita prepared statements
    return psycopg.connect(url, autocommit=True, prepare_threshold=None, connect_timeout=20)


def executar_sql(conn, sql: str) -> None:
    with conn.cursor() as cur:
        cur.execute(sql)


def executar_arquivo(conn, caminho: str) -> None:
    executar_sql(conn, open(caminho, encoding="utf-8").read())


def consultar_pg(conn, sql: str, params=None) -> pd.DataFrame:
    with conn.cursor() as cur:
        cur.execute(sql, params)
        linhas = cur.fetchall()
        colunas = [d.name for d in cur.description]
    return pd.DataFrame(linhas, columns=colunas)


def copiar_df(conn, tabela: str, df: pd.DataFrame, colunas_inteiras=(), lote: int = 200_000) -> int:
    """Carrega um DataFrame com COPY ... FROM STDIN (CSV), em lotes. Devolve o número de linhas."""
    df = df.copy()
    for c in colunas_inteiras:
        if c in df.columns:
            df[c] = df[c].astype("Int64")      # evita '3.0' em colunas inteiras com nulos
    colunas = ", ".join(df.columns)
    with conn.cursor() as cur:
        with cur.copy(f"COPY {tabela} ({colunas}) FROM STDIN WITH (FORMAT csv)") as copia:
            for inicio in range(0, len(df), lote):
                buffer = io.StringIO()
                df.iloc[inicio:inicio + lote].to_csv(buffer, index=False, header=False)
                copia.write(buffer.getvalue())
    return len(df)


def latencia_pg(conn, n: int = 10) -> float:
    tempos = []
    for _ in range(n):
        inicio = time.perf_counter()
        consultar_pg(conn, "SELECT 1")
        tempos.append((time.perf_counter() - inicio) * 1000)
    return round(statistics.median(tempos), 1)


def explain_pg(conn, sql: str) -> tuple[float, str]:
    """Executa EXPLAIN ANALYZE e devolve (tempo de execução no servidor em ms, plano em texto)."""
    plano = consultar_pg(conn, f"EXPLAIN (ANALYZE, BUFFERS) {sql}").iloc[:, 0].tolist()
    texto = "\n".join(plano)
    achado = re.search(r"Execution Time: ([\d.]+) ms", texto)
    return (float(achado.group(1)) if achado else float("nan")), texto


# ---------------------------------------------------------------------------
# MongoDB Atlas
# ---------------------------------------------------------------------------
def conectar_mongo(uri: str, banco: str = "dw_queimadas"):
    from pymongo import MongoClient
    cliente = MongoClient(uri, serverSelectionTimeoutMS=20_000)
    cliente.admin.command("ping")
    return cliente, cliente[banco]


def latencia_mongo(db, n: int = 10) -> float:
    tempos = []
    for _ in range(n):
        inicio = time.perf_counter()
        db.command("ping")
        tempos.append((time.perf_counter() - inicio) * 1000)
    return round(statistics.median(tempos), 1)


def _limpo(v):
    """NaN/NaT -> None; tipos numpy -> tipos Python (o BSON não aceita numpy)."""
    if v is None:
        return None
    if isinstance(v, float) and np.isnan(v):
        return None
    if isinstance(v, (np.integer,)):
        return int(v)
    if isinstance(v, (np.floating,)):
        return None if np.isnan(v) else float(v)
    if isinstance(v, (np.bool_,)):
        return bool(v)
    if v is pd.NaT:
        return None
    return v


def documentos_focos(pdf: pd.DataFrame):
    """Converte linhas desnormalizadas (fato + dimensões) em documentos da coleção focos."""
    pdf = pdf.copy()
    pdf["data"] = pd.to_datetime(pdf["data"])
    for r in pdf.itertuples(index=False):
        yield {
            "data": r.data.to_pydatetime(),
            "hora": _limpo(r.hora),
            "tempo": {"ano": int(r.ano), "mes": int(r.mes), "periodo_seco": bool(r.periodo_seco)},
            "local": {"municipio": r.municipio, "uf": r.uf_sigla, "uf_nome": r.uf_nome, "regiao": r.regiao},
            "satelite": r.satelite, "sensor": r.sensor, "orbita": r.orbita, "bioma": r.bioma,
            "medidas": {"frp": _limpo(r.frp), "risco_fogo": _limpo(r.risco_fogo),
                        "precipitacao": _limpo(r.precipitacao),
                        "dias_sem_chuva": _limpo(r.numero_dias_sem_chuva)},
        }


def documentos_tabela(pdf: pd.DataFrame):
    for registro in pdf.to_dict("records"):
        yield {k: _limpo(v) for k, v in registro.items()}


def inserir_em_lotes(colecao, documentos, lote: int = 10_000) -> int:
    total, buffer = 0, []
    for doc in documentos:
        buffer.append(doc)
        if len(buffer) >= lote:
            colecao.insert_many(buffer, ordered=False)
            total += len(buffer)
            buffer = []
    if buffer:
        colecao.insert_many(buffer, ordered=False)
        total += len(buffer)
    return total


def consultar_mongo(db, colecao: str, pipeline: list) -> pd.DataFrame:
    return pd.DataFrame(list(db[colecao].aggregate(pipeline, allowDiskUse=True)))


def usa_indice_mongo(db, colecao: str, pipeline: list) -> tuple[bool, str]:
    plano = db.command("explain", {"aggregate": colecao, "pipeline": pipeline, "cursor": {}},
                       verbosity="queryPlanner")
    texto = str(plano)
    return ("IXSCAN" in texto), ("IXSCAN" if "IXSCAN" in texto else "COLLSCAN" if "COLLSCAN" in texto else "?")


# ---------------------------------------------------------------------------
# Validação cruzada
# ---------------------------------------------------------------------------
def comparar(a: pd.DataFrame, b: pd.DataFrame, tolerancia: float = 0.06) -> tuple[bool, str]:
    """Compara dois resultados ignorando a ordem das linhas e pequenas diferenças de arredondamento."""
    if a.shape[0] != b.shape[0]:
        return False, f"linhas diferentes ({a.shape[0]} x {b.shape[0]})"
    faltando = [c for c in a.columns if c not in b.columns]
    if faltando:
        return False, f"colunas ausentes: {faltando}"
    a, b = a.copy(), b[list(a.columns)].copy()
    numericas = []
    for c in a.columns:
        na, nb = pd.to_numeric(a[c], errors="coerce"), pd.to_numeric(b[c], errors="coerce")
        if na.notna().all() and nb.notna().all():
            a[c], b[c] = na.astype(float), nb.astype(float)
            numericas.append(c)
        else:
            a[c], b[c] = a[c].astype(str).str.strip(), b[c].astype(str).str.strip()
    a = a.sort_values(list(a.columns)).reset_index(drop=True)
    b = b.sort_values(list(b.columns)).reset_index(drop=True)
    for c in a.columns:
        if c in numericas:
            if not np.allclose(a[c], b[c], atol=tolerancia, rtol=1e-6):
                return False, f"valores diferentes em '{c}'"
        elif not (a[c] == b[c]).all():
            return False, f"textos diferentes em '{c}'"
    return True, "idêntico"
