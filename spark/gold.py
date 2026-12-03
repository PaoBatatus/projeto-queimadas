"""Camada Gold: data warehouse em esquema estrela (Projeto Queimadas - Parte 2).

Processo de negócio: monitoramento de focos de fogo por satélite.
Granularidade da fato: uma detecção (um foco registrado por um satélite em uma
passagem, num ponto). Quatro dimensões: tempo, local, satélite e bioma.
"""

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from silver import normalizar

SILVER_FOCOS = "/datalake/silver/focos"
SILVER_POP = "/datalake/silver/populacao_uf"
GOLD = "/datalake/gold"

TABELAS = {
    "dim_tempo": f"{GOLD}/dim_tempo",
    "dim_local": f"{GOLD}/dim_local",
    "dim_satelite": f"{GOLD}/dim_satelite",
    "dim_bioma": f"{GOLD}/dim_bioma",
    "fato_focos": f"{GOLD}/fato_focos",
    "agg_mensal_uf": f"{GOLD}/agg_mensal_uf",
    "agg_anual_uf_taxa": f"{GOLD}/agg_anual_uf_taxa",
    "agg_bioma_mes": f"{GOLD}/agg_bioma_mes",
    "agg_satelite_ano": f"{GOLD}/agg_satelite_ano",
}

SATELITE_REFERENCIA = "AQUA_M-T"
BIOMA_NULO = "Não informado"
MESES = ["janeiro", "fevereiro", "março", "abril", "maio", "junho", "julho",
         "agosto", "setembro", "outubro", "novembro", "dezembro"]
DIAS = ["domingo", "segunda", "terça", "quarta", "quinta", "sexta", "sábado"]


def _sk(df: DataFrame, nome: str, ordem: list[str]) -> DataFrame:
    """Chave substituta sequencial (1, 2, 3...) ordenada pela chave natural."""
    return df.withColumn(nome, F.row_number().over(Window.orderBy(*ordem)).cast("int"))


# ---------------------------------------------------------------------------
# Dimensões
# ---------------------------------------------------------------------------
def dim_tempo(spark: SparkSession, inicio: str = "2010-01-01", fim: str = "2025-12-31") -> DataFrame:
    """Calendário completo (um registro por dia), inclusive dias sem detecção."""
    cal = spark.sql(f"SELECT explode(sequence(to_date('{inicio}'), to_date('{fim}'), "
                    f"interval 1 day)) AS data")
    cal = (cal.withColumn("ano", F.year("data").cast("smallint"))
              .withColumn("trimestre", F.quarter("data").cast("smallint"))
              .withColumn("mes", F.month("data").cast("smallint"))
              .withColumn("nome_mes", F.element_at(F.array(*[F.lit(m) for m in MESES]), F.month("data")))
              .withColumn("dia", F.dayofmonth("data").cast("smallint"))
              .withColumn("dia_semana", F.dayofweek("data").cast("smallint"))
              .withColumn("nome_dia_semana", F.element_at(F.array(*[F.lit(d) for d in DIAS]),
                                                          F.dayofweek("data")))
              .withColumn("periodo_seco", F.col("mes").between(7, 10)))
    return _sk(cal, "sk_tempo", ["data"]).select(
        "sk_tempo", "data", "ano", "trimestre", "mes", "nome_mes", "dia",
        "dia_semana", "nome_dia_semana", "periodo_seco")


def chave_municipio(col):
    """Harmoniza a grafia do município entre anos: maiúsculas, sem acento, sem pontuação.

    Ex.: 'São Félix do Xingu', 'SAO FELIX DO XINGU' e "SÃO FÉLIX DO XINGU " viram a mesma chave.
    """
    return F.trim(F.regexp_replace(F.regexp_replace(normalizar(col), r"[^A-Z0-9 ]", " "), r"\s+", " "))


def dim_local(silver: DataFrame, populacao: DataFrame) -> DataFrame:
    """Município + UF + região (geografia). Nome oficial da UF vem da tabela de população.

    Uma linha por (UF, chave do município). O nome exibido é a grafia mais frequente.
    """
    ufs = populacao.select("uf_sigla", "uf_nome").distinct()
    grafias = (silver.withColumn("municipio_chave", chave_municipio(F.col("municipio")))
                     .groupBy("uf_sigla", "codigo_uf", "regiao", "municipio_chave", "municipio").count())
    mais_frequente = Window.partitionBy("uf_sigla", "municipio_chave").orderBy(F.desc("count"), "municipio")
    loc = (grafias.withColumn("ordem", F.row_number().over(mais_frequente))
                  .where("ordem = 1")
                  .join(F.broadcast(ufs), "uf_sigla", "left"))
    return _sk(loc, "sk_local", ["uf_sigla", "municipio_chave"]).select(
        "sk_local", "municipio", "municipio_chave", "uf_sigla", "uf_nome", "codigo_uf", "regiao")


def grafias_municipio(silver: DataFrame) -> DataFrame:
    """Municípios que aparecem com mais de uma grafia na Silver (para o log de limpeza)."""
    return (silver.withColumn("municipio_chave", chave_municipio(F.col("municipio")))
                  .groupBy("uf_sigla", "municipio_chave")
                  .agg(F.countDistinct("municipio").alias("grafias"),
                       F.collect_set("municipio").alias("exemplos"),
                       F.count(F.lit(1)).alias("deteccoes"))
                  .where("grafias > 1"))


def _sensor(col):
    return (F.when(col.startswith("AQUA") | col.startswith("TERRA"), "MODIS")
             .when(col.startswith("NPP") | col.startswith("NOAA-20") | col.startswith("NOAA-21"), "VIIRS")
             .when(col.startswith("NOAA") | col.startswith("METOP"), "AVHRR")
             .when(col.isin("GOES-16", "GOES-17", "GOES-18", "GOES-19"), "ABI")
             .when(col.startswith("GOES"), "GOES Imager")
             .when(col.startswith("MSG"), "SEVIRI")
             .otherwise("outro"))


def dim_satelite(silver: DataFrame) -> DataFrame:
    """Satélite, família de sensor, órbita e cobertura de FRP medida na própria base."""
    sat = (silver.groupBy("satelite")
                 .agg(F.round(100 * F.avg(F.col("frp").isNotNull().cast("double")), 2)
                       .alias("frp_disponivel_pct"))
                 .withColumn("sensor", _sensor(F.col("satelite")))
                 .withColumn("orbita", F.when(F.col("satelite").startswith("GOES") |
                                              F.col("satelite").startswith("MSG"), "geoestacionária")
                                        .otherwise("polar"))
                 .withColumn("satelite_referencia", F.col("satelite") == SATELITE_REFERENCIA)
                 .withColumn("tem_frp", F.col("frp_disponivel_pct") >= 50))
    return _sk(sat, "sk_satelite", ["satelite"]).select(
        "sk_satelite", "satelite", "sensor", "orbita", "satelite_referencia",
        "tem_frp", "frp_disponivel_pct")


def dim_bioma(silver: DataFrame) -> DataFrame:
    bio = silver.select(F.coalesce("bioma", F.lit(BIOMA_NULO)).alias("bioma")).distinct()
    return _sk(bio, "sk_bioma", ["bioma"]).select("sk_bioma", "bioma")


# ---------------------------------------------------------------------------
# Fato
# ---------------------------------------------------------------------------
def fato_focos(silver: DataFrame, dt: DataFrame, dl: DataFrame, ds: DataFrame, db: DataFrame) -> DataFrame:
    """Uma linha por detecção. Todas as dimensões são pequenas: broadcast join."""
    return (silver
            .withColumn("bioma", F.coalesce("bioma", F.lit(BIOMA_NULO)))
            .join(F.broadcast(dt.select("sk_tempo", "data")), "data")
            .withColumn("municipio_chave", chave_municipio(F.col("municipio")))
            .join(F.broadcast(dl.select("sk_local", "uf_sigla", "municipio_chave")), ["uf_sigla", "municipio_chave"])
            .join(F.broadcast(ds.select("sk_satelite", "satelite")), "satelite")
            .join(F.broadcast(db), "bioma")
            .select("sk_tempo", "sk_local", "sk_satelite", "sk_bioma",
                    "hora", "latitude", "longitude",
                    F.lit(1).cast("tinyint").alias("qtd_focos"),
                    "frp", "risco_fogo", "precipitacao", "numero_dias_sem_chuva",
                    "flag_outlier_frp", "ano"))


# ---------------------------------------------------------------------------
# Tabelas agregadas (indicadores principais)
# ---------------------------------------------------------------------------
def _fato_dims(spark: SparkSession) -> DataFrame:
    f = spark.table("dw.fato_focos")
    return (f.join(F.broadcast(spark.table("dw.dim_tempo").drop("ano")), "sk_tempo")
             .join(F.broadcast(spark.table("dw.dim_local")), "sk_local")
             .join(F.broadcast(spark.table("dw.dim_satelite")), "sk_satelite")
             .join(F.broadcast(spark.table("dw.dim_bioma")), "sk_bioma"))


def agregadas(spark: SparkSession, populacao: DataFrame) -> dict[str, DataFrame]:
    fd = _fato_dims(spark)
    ref = fd.where("satelite_referencia")

    mensal_uf = (ref.groupBy("ano", "mes", "uf_sigla", "regiao")
                    .agg(F.sum("qtd_focos").cast("int").alias("deteccoes"),
                         F.round(F.avg("frp"), 2).alias("frp_medio"),
                         F.round(F.avg("risco_fogo"), 3).alias("risco_fogo_medio")))

    anual_uf = (ref.groupBy("ano", "uf_sigla")
                   .agg(F.sum("qtd_focos").cast("int").alias("deteccoes"))
                   .join(F.broadcast(populacao.select("ano", "uf_sigla", "uf_nome", "regiao",
                                                      "populacao", "fonte_populacao")),
                         ["ano", "uf_sigla"], "right")
                   .fillna({"deteccoes": 0})
                   .withColumn("focos_por_100_mil",
                               F.round(F.col("deteccoes") / F.col("populacao") * 1e5, 2)))

    bioma_mes = (ref.groupBy("bioma", "ano", "mes")
                    .agg(F.sum("qtd_focos").cast("int").alias("deteccoes")))

    satelite_ano = (fd.groupBy("satelite", "sensor", "ano")
                      .agg(F.sum("qtd_focos").cast("int").alias("deteccoes"),
                           F.sum(F.col("frp").isNull().cast("int")).alias("frp_ausente"))
                      .withColumn("frp_ausente_pct",
                                  F.round(100 * F.col("frp_ausente") / F.col("deteccoes"), 2)))

    return {"agg_mensal_uf": mensal_uf, "agg_anual_uf_taxa": anual_uf,
            "agg_bioma_mes": bioma_mes, "agg_satelite_ano": satelite_ano}


# ---------------------------------------------------------------------------
# Catálogo
# ---------------------------------------------------------------------------
def registrar_catalogo(spark: SparkSession, tabelas=None) -> None:
    """Registra as tabelas da Gold no catálogo do Spark (banco 'dw') como tabelas externas.

    O catálogo padrão do Spark é em memória: rode esta função no início de cada
    notebook que consulte a Gold com SQL (os dados ficam no HDFS; só o registro é refeito).
    """
    spark.sql(f"CREATE DATABASE IF NOT EXISTS dw LOCATION '{GOLD}'")
    for nome in (tabelas or TABELAS):
        spark.sql(f"DROP TABLE IF EXISTS dw.{nome}")       # tabela externa: não apaga os dados
        spark.catalog.createTable(f"dw.{nome}", path=TABELAS[nome], source="parquet")
        if nome == "fato_focos":
            try:
                spark.sql("MSCK REPAIR TABLE dw.fato_focos")  # reconhece as partições ano=AAAA
            except Exception:
                pass


def ler_consultas(caminho: str) -> dict[str, tuple[str, str]]:
    """Lê warehouse/consultas_sparksql.sql -> {'Q1': (título, sql), ...}."""
    consultas, atual, titulo, linhas = {}, None, "", []
    for linha in open(caminho, encoding="utf-8"):
        if linha.startswith("-- Q") and ":" in linha:
            if atual:
                consultas[atual] = (titulo, "".join(linhas).strip().rstrip(";"))
            cabecalho = linha[3:].strip()
            atual, titulo = cabecalho.split(":", 1)[0].strip(), cabecalho.split(":", 1)[1].strip()
            linhas = []
        elif atual:
            linhas.append(linha)
    if atual:
        consultas[atual] = (titulo, "".join(linhas).strip().rstrip(";"))
    return consultas


# Descrições para o dicionário da Gold
DESCRICOES = {
    "sk_tempo": "Chave substituta do dia", "data": "Data do dia", "ano": "Ano",
    "trimestre": "Trimestre (1 a 4)", "mes": "Mês (1 a 12)", "nome_mes": "Nome do mês",
    "dia": "Dia do mês", "dia_semana": "Dia da semana (1 = domingo)", "nome_dia_semana": "Nome do dia da semana",
    "periodo_seco": "Mês entre julho e outubro (estação seca na maior parte do país)",
    "sk_local": "Chave substituta do município", "municipio": "Nome do município (grafia mais frequente no INPE)",
    "municipio_chave": "Nome harmonizado (maiúsculas, sem acento e pontuação) usado como chave natural",
    "uf_sigla": "Sigla da UF", "uf_nome": "Nome oficial da UF (IBGE)", "codigo_uf": "Código IBGE da UF",
    "regiao": "Grande região (IBGE)",
    "sk_satelite": "Chave substituta do satélite", "satelite": "Nome do satélite/sensor no INPE",
    "sensor": "Família do sensor (MODIS, VIIRS, AVHRR, ABI, SEVIRI...)",
    "orbita": "Órbita polar ou geoestacionária",
    "satelite_referencia": "Verdadeiro para o satélite de referência do INPE (AQUA_M-T)",
    "tem_frp": "Verdadeiro se o satélite mede FRP em pelo menos 50% das detecções",
    "frp_disponivel_pct": "Percentual de detecções do satélite com FRP medido",
    "sk_bioma": "Chave substituta do bioma", "bioma": "Bioma (inclui 'Não informado')",
    "hora": "Hora da passagem (UTC)", "latitude": "Latitude do centro do pixel (graus)",
    "longitude": "Longitude do centro do pixel (graus)",
    "qtd_focos": "Medida aditiva: 1 por detecção (soma = número de detecções)",
    "frp": "Medida não aditiva: potência radiativa do fogo (MW); usar média/mediana",
    "risco_fogo": "Medida não aditiva: risco de fogo previsto (0 a 1)",
    "precipitacao": "Medida não aditiva: precipitação acumulada no dia até a detecção (mm)",
    "numero_dias_sem_chuva": "Medida não aditiva: dias sem chuva até a detecção",
    "flag_outlier_frp": "FRP fora dos limites do IQR do próprio satélite",
    "deteccoes": "Medida aditiva: número de detecções", "frp_medio": "FRP médio (MW)",
    "risco_fogo_medio": "Risco de fogo médio", "populacao": "População da UF no ano",
    "fonte_populacao": "Origem da população: estimativa, censo ou interpolada",
    "focos_por_100_mil": "Medida derivada (não aditiva): detecções / população x 100.000",
    "frp_ausente": "Detecções sem FRP", "frp_ausente_pct": "Percentual de detecções sem FRP",
}


# ---------------------------------------------------------------------------
# Visões temporárias (alternativa ao catálogo, sem depender do registro de partições)
# ---------------------------------------------------------------------------
def registrar_views(spark: SparkSession, prefixo: str = "dw_", caminhos: dict | None = None) -> None:
    """Registra cada tabela da Gold como visão temporária lida direto do Parquet (dw_fato_focos, ...).

    spark.read.parquet sempre descobre as partições ano=AAAA; o catálogo em memória,
    numa sessão nova, pode registrar a tabela particionada sem as partições (e ela
    aparece vazia). As consultas usam sql_views() para trocar 'dw.' pelo prefixo.
    """
    for nome, caminho in {**TABELAS, **(caminhos or {})}.items():
        spark.read.parquet(caminho).createOrReplaceTempView(f"{prefixo}{nome}")


def sql_views(sql: str, prefixo: str = "dw_") -> str:
    return sql.replace("dw.", prefixo)
