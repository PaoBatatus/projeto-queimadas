"""Regras da camada Silver (Projeto Queimadas - Parte 2).

Reimplementa em PySpark as decisões do log de limpeza da Parte 1 e acrescenta a
decodificação da UF (sigla, código IBGE e região) e a linhagem (arquivo de origem
e data de ingestão). Usado por notebooks/02_silver.ipynb e pelos benchmarks.
"""

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField,
                               StructType)

BRONZE_CSV = "/datalake/bronze/queimadas_csv"
BRONZE_IBGE = "/datalake/bronze/ibge/populacao"
SILVER_FOCOS = "/datalake/silver/focos"
SILVER_POP = "/datalake/silver/populacao_uf"

# Schema explícito do CSV do INPE (13 colunas, igual em todos os anos 2010-2025)
SCHEMA_BRONZE = StructType([
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("data_pas", StringType()),
    StructField("satelite", StringType()),
    StructField("pais", StringType()),
    StructField("estado", StringType()),
    StructField("municipio", StringType()),
    StructField("bioma", StringType()),
    StructField("numero_dias_sem_chuva", DoubleType()),
    StructField("precipitacao", DoubleType()),
    StructField("risco_fogo", DoubleType()),
    StructField("id_area_industrial", IntegerType()),
    StructField("frp", DoubleType()),
])

COLUNAS_ORIGINAIS = [c.name for c in SCHEMA_BRONZE.fields]
COLUNAS_SENTINELA = ["numero_dias_sem_chuva", "precipitacao", "risco_fogo"]
SENTINELA = -999

# Código IBGE, sigla, nome e região das 27 UFs
UFS = [
    ("11", "RO", "Rondônia", "Norte"), ("12", "AC", "Acre", "Norte"),
    ("13", "AM", "Amazonas", "Norte"), ("14", "RR", "Roraima", "Norte"),
    ("15", "PA", "Pará", "Norte"), ("16", "AP", "Amapá", "Norte"),
    ("17", "TO", "Tocantins", "Norte"),
    ("21", "MA", "Maranhão", "Nordeste"), ("22", "PI", "Piauí", "Nordeste"),
    ("23", "CE", "Ceará", "Nordeste"), ("24", "RN", "Rio Grande do Norte", "Nordeste"),
    ("25", "PB", "Paraíba", "Nordeste"), ("26", "PE", "Pernambuco", "Nordeste"),
    ("27", "AL", "Alagoas", "Nordeste"), ("28", "SE", "Sergipe", "Nordeste"),
    ("29", "BA", "Bahia", "Nordeste"),
    ("31", "MG", "Minas Gerais", "Sudeste"), ("32", "ES", "Espírito Santo", "Sudeste"),
    ("33", "RJ", "Rio de Janeiro", "Sudeste"), ("35", "SP", "São Paulo", "Sudeste"),
    ("41", "PR", "Paraná", "Sul"), ("42", "SC", "Santa Catarina", "Sul"),
    ("43", "RS", "Rio Grande do Sul", "Sul"),
    ("50", "MS", "Mato Grosso do Sul", "Centro-Oeste"), ("51", "MT", "Mato Grosso", "Centro-Oeste"),
    ("52", "GO", "Goiás", "Centro-Oeste"), ("53", "DF", "Distrito Federal", "Centro-Oeste"),
]

_COM_ACENTO = "áàâãäéèêëíìîïóòôõöúùûüçÁÀÂÃÄÉÈÊËÍÌÎÏÓÒÔÕÖÚÙÛÜÇ"
_SEM_ACENTO = "aaaaaeeeeiiiiooooouuuucAAAAAEEEEIIIIOOOOOUUUUC"


def normalizar(coluna):
    """Maiúsculas, sem acentos e sem espaços nas pontas (chave de junção)."""
    return F.upper(F.trim(F.translate(coluna, _COM_ACENTO, _SEM_ACENTO)))


def normalizar_py(texto: str) -> str:
    return texto.translate(str.maketrans(_COM_ACENTO, _SEM_ACENTO)).strip().upper()


def tabela_ufs(spark: SparkSession) -> DataFrame:
    linhas = [(c, s, n, r, normalizar_py(n)) for c, s, n, r in UFS]
    return spark.createDataFrame(linhas, "codigo_uf string, uf_sigla string, uf_nome string, "
                                         "regiao string, estado_chave string")


# ---------------------------------------------------------------------------
# Leitura
# ---------------------------------------------------------------------------
def ler_bronze(spark: SparkSession, schema=SCHEMA_BRONZE, inferir: bool = False) -> DataFrame:
    """Lê os CSVs da Bronze. A pasta ano=AAAA vira a coluna 'ano_arquivo'."""
    leitor = spark.read.option("header", True).option("encoding", "UTF-8")
    if inferir:
        df = leitor.option("inferSchema", True).csv(BRONZE_CSV)
    else:
        df = leitor.schema(schema).csv(BRONZE_CSV)
    return df.withColumnRenamed("ano", "ano_arquivo")


# ---------------------------------------------------------------------------
# Regras (na ordem do log de limpeza)
# ---------------------------------------------------------------------------
def remover_duplicatas(df: DataFrame) -> DataFrame:
    """Regra 1: duplicatas exatas nas 13 colunas originais (o ano vem do arquivo)."""
    return df.dropDuplicates(COLUNAS_ORIGINAIS + ["ano_arquivo"])


def auditoria(df: DataFrame) -> DataFrame:
    """Contagens por ano usadas no log de limpeza e na validação contra a Parte 1."""
    dias = F.col("numero_dias_sem_chuva")
    data_ok = F.to_timestamp("data_pas", "yyyy-MM-dd HH:mm:ss")
    return (df.groupBy("ano_arquivo").agg(
        F.count(F.lit(1)).alias("linhas"),
        *[F.sum(F.when(F.col(c) == SENTINELA, 1).otherwise(0)).alias(f"sentinela_{c}")
          for c in COLUNAS_SENTINELA],
        F.sum(F.when((dias != SENTINELA) & (dias != F.floor(dias)), 1).otherwise(0))
         .alias("dias_fracionarios"),
        F.sum(F.when(F.col("frp").isNull(), 1).otherwise(0)).alias("frp_ausente"),
        F.sum(F.when(F.col("bioma").isNull(), 1).otherwise(0)).alias("bioma_ausente"),
        F.sum(F.when(~F.col("latitude").between(-90, 90) | F.col("latitude").isNull(), 1)
              .otherwise(0)).alias("latitude_invalida"),
        F.sum(F.when(~F.col("longitude").between(-180, 180) | F.col("longitude").isNull(), 1)
              .otherwise(0)).alias("longitude_invalida"),
        F.sum(F.when(data_ok.isNull(), 1).otherwise(0)).alias("data_invalida"),
    ).orderBy("ano_arquivo"))


def tratar_sentinelas(df: DataFrame) -> DataFrame:
    """Regra 2: -999 é código inválido (INPE) -> nulo; as linhas são mantidas."""
    for c in COLUNAS_SENTINELA:
        df = df.withColumn(c, F.when(F.col(c) == SENTINELA, None).otherwise(F.col(c)))
    return df


def tipar(df: DataFrame, dias_inteiro: bool = True) -> DataFrame:
    """Regra 3: data_pas -> timestamp; dias sem chuva -> inteiro; colunas de tempo."""
    df = (df.withColumn("data_hora", F.to_timestamp("data_pas", "yyyy-MM-dd HH:mm:ss"))
            .withColumn("ano", F.coalesce(F.year("data_hora"), F.col("ano_arquivo")).cast("smallint"))
            .withColumn("mes", F.month("data_hora").cast("smallint"))
            .withColumn("data", F.to_date("data_hora"))
            .withColumn("hora", F.hour("data_hora").cast("smallint")))
    if dias_inteiro:
        df = df.withColumn("numero_dias_sem_chuva", F.col("numero_dias_sem_chuva").cast("int"))
    return df


def decodificar_uf(df: DataFrame, ufs: DataFrame) -> DataFrame:
    """Regra 4: nome do estado -> sigla, código IBGE e região (broadcast: 27 linhas)."""
    return (df.withColumn("estado_chave", normalizar(F.col("estado")))
              .join(F.broadcast(ufs.select("estado_chave", "uf_sigla", "codigo_uf", "regiao")),
                    "estado_chave", "left"))


def marcar_outliers_frp(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Regra 5: FRP fora de [Q1 - 1,5 IQR, Q3 + 1,5 IQR] por satélite vira flag (não exclui).

    O FRP tem escala diferente em cada sensor, por isso os limites são por satélite.
    Satélites sem FRP ficam com a flag nula.
    """
    limites = (df.where(F.col("frp").isNotNull() & (F.col("frp") > 0))
                 .groupBy("satelite")
                 .agg(F.percentile_approx("frp", [0.25, 0.75], 10000).alias("q"))
                 .select("satelite",
                         F.col("q")[0].alias("q1"), F.col("q")[1].alias("q3"))
                 .withColumn("iqr", F.col("q3") - F.col("q1"))
                 .withColumn("lim_inf", F.col("q1") - 1.5 * F.col("iqr"))
                 .withColumn("lim_sup", F.col("q3") + 1.5 * F.col("iqr")))
    marcado = (df.join(F.broadcast(limites.select("satelite", "lim_inf", "lim_sup")),
                       "satelite", "left")
                 .withColumn("flag_outlier_frp",
                             F.when(F.col("frp").isNull() | F.col("lim_sup").isNull(), None)
                              .otherwise((F.col("frp") < F.col("lim_inf")) |
                                         (F.col("frp") > F.col("lim_sup"))))
                 .drop("lim_inf", "lim_sup"))
    return marcado, limites


def contar_por_arquivo(bronze: DataFrame) -> DataFrame:
    """Linhas por ano e o arquivo de origem de cada ano (input_file_name), numa só leitura.

    input_file_name() só funciona logo após a leitura (antes de qualquer shuffle), por
    isso o arquivo de origem é capturado aqui e reaplicado depois por junção com o ano.
    """
    return (bronze.withColumn("_arquivo_origem", F.input_file_name())
                  .groupBy("ano_arquivo", "_arquivo_origem").count()
                  .orderBy("ano_arquivo"))


def adicionar_linhagem(df: DataFrame, linhagem: DataFrame) -> DataFrame:
    """Regra 6: arquivo de origem e data de ingestão (regra da Bronze/medalhão).

    `linhagem` tem ano_arquivo, _arquivo_origem e _data_ingestao (16 linhas: broadcast).
    """
    return df.join(F.broadcast(linhagem.select("ano_arquivo", "_arquivo_origem", "_data_ingestao")),
                   "ano_arquivo", "left")


COLUNAS_SILVER = [
    "data_hora", "data", "ano", "mes", "hora", "latitude", "longitude",
    "satelite", "pais", "estado", "uf_sigla", "codigo_uf", "regiao", "municipio", "bioma",
    "numero_dias_sem_chuva", "precipitacao", "risco_fogo", "frp", "flag_outlier_frp",
    "id_area_industrial", "_arquivo_origem", "_data_ingestao",
]


# ---------------------------------------------------------------------------
# População por UF (IBGE)
# ---------------------------------------------------------------------------
def ler_sidra(spark: SparkSession, caminho: str, fonte: str) -> DataFrame:
    """Lê um JSON da API do SIDRA (primeiro objeto = cabeçalho) e devolve UF, ano e população."""
    bruto = spark.read.option("multiLine", True).json(caminho)
    return (bruto.where(F.col("D3C").rlike(r"^\d{4}$") & F.col("V").rlike(r"^\d+$"))
                 .select(F.col("D1C").alias("codigo_uf"),
                         F.col("D3C").cast("smallint").alias("ano"),
                         F.col("V").cast("long").alias("populacao"))
                 .withColumn("fonte_populacao", F.lit(fonte)))


def montar_populacao(estimativas: DataFrame, censo2010: DataFrame, censo2022: DataFrame,
                     ufs: DataFrame, ano_ini: int = 2010, ano_fim: int = 2025) -> DataFrame:
    """Série anual por UF: estimativas + censos 2010 e 2022 + 2023 interpolado."""
    base = (estimativas.where(~F.col("ano").isin(2010, 2022, 2023))
                       .unionByName(censo2010).unionByName(censo2022)
                       .where(F.col("ano").between(ano_ini, ano_fim)))
    p22 = base.where("ano = 2022").select("codigo_uf", F.col("populacao").alias("p22"))
    p24 = base.where("ano = 2024").select("codigo_uf", F.col("populacao").alias("p24"))
    interp = (p22.join(p24, "codigo_uf")
                 .select("codigo_uf", F.lit(2023).cast("smallint").alias("ano"),
                         F.round((F.col("p22") + F.col("p24")) / 2).cast("long").alias("populacao"),
                         F.lit("interpolada_2022_2024").alias("fonte_populacao")))
    return (base.unionByName(interp)
                .join(ufs.select("codigo_uf", "uf_sigla", "uf_nome", "regiao"), "codigo_uf")
                .orderBy("ano", "codigo_uf"))
