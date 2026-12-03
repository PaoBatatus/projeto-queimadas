"""Ingestão da camada Bronze no HDFS (Projeto Queimadas - Parte 2).

Baixa os ZIPs anuais de focos do INPE (todos os satélites), envia os arquivos
originais para o HDFS, extrai o CSV de cada ano para uma pasta própria da Bronze
e registra um manifesto com URL, tamanho, linhas, colunas, cabeçalho e datas.
Também envia a população por UF (IBGE/SIDRA) e a malha estadual do IBGE.

Roda dentro do contêiner "jupyter" do docker-compose:

    docker compose exec jupyter python hdfs/ingestao_bronze.py
    docker compose exec jupyter python hdfs/ingestao_bronze.py --anos 2005 2025

Os arquivos já presentes no HDFS são pulados (use --forcar para reenviar).

Layout no HDFS:
    /datalake/bronze/queimadas/ano=AAAA/focos_br_todos-sats_AAAA.zip   (original)
    /datalake/bronze/queimadas_csv/ano=AAAA/focos_AAAA.csv            (descompactado)
    /datalake/bronze/ibge/...                                          (fontes complementares)
"""

import argparse
import csv
import json
import tempfile
import time
import zipfile
from datetime import datetime
from pathlib import Path

import requests
from pyspark.sql import SparkSession

URL_BASE = (
    "https://dataserver-coids.inpe.br/queimadas/queimadas/"
    "focos/csv/anual/Brasil_todos_sats"
)
URL_SIDRA = (
    "https://apisidra.ibge.gov.br/values/"
    "t/6579/n3/all/v/9324/p/all"
)
URL_MALHA = (
    "https://geoftp.ibge.gov.br/organizacao_do_territorio/"
    "malhas_territoriais/malhas_municipais/"
    "municipio_2020/Brasil/BR/BR_UF_2020.zip"
)

RAIZ = Path(__file__).resolve().parents[1]
PASTA_LOCAL = RAIZ / "data" / "bronze" / "inpe"
PASTA_IBGE = RAIZ / "data" / "bronze" / "ibge"
MANIFESTO = RAIZ / "docs" / "metadados_ingestao.csv"

HDFS_ZIP = "/datalake/bronze/queimadas"
HDFS_CSV = "/datalake/bronze/queimadas_csv"
HDFS_IBGE = "/datalake/bronze/ibge"

META_LINHAS = 50_000_000


# --------------------------------------------------------------------------
# Download
# --------------------------------------------------------------------------
def baixar_arquivo(url: str, destino: Path, tentativas: int = 3) -> None:
    """Baixa um arquivo em blocos, repetindo a tentativa se houver falha."""
    temporario = destino.with_suffix(destino.suffix + ".part")
    for tentativa in range(1, tentativas + 1):
        try:
            with requests.get(url, stream=True, timeout=(20, 300)) as resposta:
                resposta.raise_for_status()
                with temporario.open("wb") as arquivo:
                    for bloco in resposta.iter_content(chunk_size=1024 * 1024):
                        if bloco:
                            arquivo.write(bloco)
            temporario.replace(destino)
            return
        except requests.RequestException as erro:
            temporario.unlink(missing_ok=True)
            print(f"   tentativa {tentativa}/{tentativas} falhou: {erro}")
            if tentativa == tentativas:
                raise
            time.sleep(5 * tentativa)


# --------------------------------------------------------------------------
# Inspeção do ZIP (sem carregar o CSV na memória)
# --------------------------------------------------------------------------
def inspecionar_zip(caminho_zip: Path) -> dict:
    """Lê o cabeçalho, detecta separador e encoding e conta as linhas do CSV."""
    with zipfile.ZipFile(caminho_zip) as pacote:
        nomes_csv = [n for n in pacote.namelist() if n.lower().endswith(".csv")]
        if not nomes_csv:
            raise ValueError(f"Nenhum CSV dentro de {caminho_zip.name}")
        nome_csv = nomes_csv[0]

        with pacote.open(nome_csv) as arquivo:
            primeira = arquivo.readline()
        try:
            cabecalho = primeira.decode("utf-8-sig")
            encoding = "utf-8"
        except UnicodeDecodeError:
            cabecalho = primeira.decode("latin-1")
            encoding = "latin-1"
        cabecalho = cabecalho.strip()
        separador = ";" if cabecalho.count(";") > cabecalho.count(",") else ","
        colunas = [c.strip().strip('"') for c in cabecalho.split(separador)]

        # Conta quebras de linha em blocos de 16 MB
        quebras, ultimo = 0, b"\n"
        with pacote.open(nome_csv) as arquivo:
            while True:
                bloco = arquivo.read(16 * 1024 * 1024)
                if not bloco:
                    break
                quebras += bloco.count(b"\n")
                ultimo = bloco[-1:]
        total_linhas = quebras + (0 if ultimo == b"\n" else 1)

    return {
        "csv_interno": nome_csv,
        "encoding": encoding,
        "separador": separador,
        "colunas": len(colunas),
        "cabecalho": "|".join(colunas),
        "linhas": total_linhas - 1,  # sem o cabeçalho
    }


# --------------------------------------------------------------------------
# HDFS via API do Hadoop (pela JVM do Spark; não precisa do cliente hdfs)
# --------------------------------------------------------------------------
class HDFS:
    def __init__(self, spark: SparkSession):
        self.jvm = spark._jvm
        conf = spark._jsc.hadoopConfiguration()
        self.fs = self.jvm.org.apache.hadoop.fs.FileSystem.get(conf)

    def _p(self, caminho: str):
        return self.jvm.org.apache.hadoop.fs.Path(caminho)

    def existe(self, caminho: str) -> bool:
        return self.fs.exists(self._p(caminho))

    def enviar(self, local: Path, destino: str) -> None:
        """Copia um arquivo local para o caminho completo de destino no HDFS."""
        pasta = destino.rsplit("/", 1)[0]
        self.fs.mkdirs(self._p(pasta))
        self.fs.copyFromLocalFile(False, True, self._p(f"file://{local}"), self._p(destino))

    def tamanho(self, caminho: str) -> int:
        return self.fs.getContentSummary(self._p(caminho)).getLength()


# --------------------------------------------------------------------------
# Etapas
# --------------------------------------------------------------------------
def ingerir_ano(ano: int, hdfs: HDFS, forcar: bool, com_csv: bool) -> dict:
    nome_zip = f"focos_br_todos-sats_{ano}.zip"
    url = f"{URL_BASE}/{nome_zip}"
    local_zip = PASTA_LOCAL / nome_zip
    destino_zip = f"{HDFS_ZIP}/ano={ano}/{nome_zip}"
    destino_csv = f"{HDFS_CSV}/ano={ano}/focos_{ano}.csv"

    if local_zip.exists():
        print(f"{ano}: ZIP já baixado; reutilizando.")
    else:
        print(f"{ano}: baixando {url}")
        baixar_arquivo(url, local_zip)

    info = inspecionar_zip(local_zip)
    print(f"{ano}: {info['linhas']:,} linhas, {info['colunas']} colunas, "
          f"separador '{info['separador']}', {info['encoding']}")

    if forcar or not hdfs.existe(destino_zip):
        hdfs.enviar(local_zip, destino_zip)
        print(f"{ano}: ZIP enviado para {destino_zip}")
    else:
        print(f"{ano}: ZIP já está no HDFS; pulando.")

    if com_csv:
        if forcar or not hdfs.existe(destino_csv):
            with tempfile.TemporaryDirectory() as tmp:
                with zipfile.ZipFile(local_zip) as pacote:
                    extraido = Path(pacote.extract(info["csv_interno"], tmp))
                hdfs.enviar(extraido, destino_csv)
            print(f"{ano}: CSV enviado para {destino_csv}")
        else:
            print(f"{ano}: CSV já está no HDFS; pulando.")

    return {
        "ano": ano,
        "url": url,
        "arquivo": nome_zip,
        "tamanho_bytes": local_zip.stat().st_size,
        "data_download": datetime.fromtimestamp(local_zip.stat().st_mtime)
        .astimezone().isoformat(timespec="seconds"),
        **info,
        "data_ingestao": datetime.now().astimezone().isoformat(timespec="seconds"),
        "hdfs_zip": destino_zip,
        "hdfs_csv": destino_csv if com_csv else "",
    }


def ingerir_ibge(hdfs: HDFS, forcar: bool) -> None:
    PASTA_IBGE.mkdir(parents=True, exist_ok=True)

    pop = PASTA_IBGE / "sidra_6579_populacao_uf.json"
    if not pop.exists():
        print("IBGE: baixando população por UF (SIDRA 6579, todos os anos)")
        baixar_arquivo(URL_SIDRA, pop)
    destino = f"{HDFS_IBGE}/populacao/{pop.name}"
    if forcar or not hdfs.existe(destino):
        hdfs.enviar(pop, destino)

    dados = json.loads(pop.read_text(encoding="utf-8"))
    anos = sorted({linha["D3C"] for linha in dados[1:]})
    print(f"IBGE: população disponível para os anos {', '.join(anos)}")

    malha = PASTA_IBGE / "BR_UF_2020.zip"
    if not malha.exists():
        print("IBGE: baixando malha estadual 2020")
        baixar_arquivo(URL_MALHA, malha)
    destino = f"{HDFS_IBGE}/malha/{malha.name}"
    if forcar or not hdfs.existe(destino):
        hdfs.enviar(malha, destino)
    print("IBGE: população e malha no HDFS.")


def gravar_manifesto(registros: list[dict]) -> int:
    """Atualiza o manifesto (mantém anos de execuções anteriores) e devolve o total de linhas."""
    MANIFESTO.parent.mkdir(parents=True, exist_ok=True)
    antigos = {}
    if MANIFESTO.exists():
        with MANIFESTO.open(encoding="utf-8") as f:
            antigos = {int(r["ano"]): r for r in csv.DictReader(f)}
    for r in registros:
        antigos[int(r["ano"])] = r
    linhas = [antigos[a] for a in sorted(antigos)]
    with MANIFESTO.open("w", newline="", encoding="utf-8") as f:
        escritor = csv.DictWriter(f, fieldnames=list(registros[0].keys()))
        escritor.writeheader()
        escritor.writerows(linhas)
    return sum(int(r["linhas"]) for r in linhas)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--anos", nargs=2, type=int, default=[2010, 2025],
                        metavar=("INICIO", "FIM"), help="intervalo de anos (inclusivo)")
    parser.add_argument("--forcar", action="store_true", help="reenvia arquivos já presentes")
    parser.add_argument("--sem-csv", action="store_true", help="não extrai os CSVs para o HDFS")
    parser.add_argument("--sem-ibge", action="store_true", help="não baixa os dados do IBGE")
    args = parser.parse_args()

    PASTA_LOCAL.mkdir(parents=True, exist_ok=True)

    # local[1]: só usamos a JVM para falar com o HDFS, sem ocupar os workers
    spark = (SparkSession.builder.appName("ingestao_bronze")
             .master("local[1]").getOrCreate())
    hdfs = HDFS(spark)

    inicio = time.perf_counter()
    registros = []
    for ano in range(args.anos[0], args.anos[1] + 1):
        registros.append(ingerir_ano(ano, hdfs, args.forcar, not args.sem_csv))
        total = gravar_manifesto(registros)  # grava a cada ano, para não perder progresso

    if not args.sem_ibge:
        ingerir_ibge(hdfs, args.forcar)

    print(f"\nTotal de linhas no manifesto (todos os anos já ingeridos): {total:,}")
    print(f"Tamanho da Bronze no HDFS: {hdfs.tamanho('/datalake/bronze') / 1024**3:.2f} GiB "
          "(sem contar a replicação)")
    print(f"Manifesto: {MANIFESTO}")
    print(f"Tempo total: {(time.perf_counter() - inicio) / 60:.1f} min")

    cabecalhos = {r["cabecalho"] for r in registros}
    if len(cabecalhos) > 1:
        print("\nAVISO: os anos têm cabeçalhos diferentes. Veja a coluna 'cabecalho' do "
              "manifesto; isso entra na harmonização da Silver.")
    if total < META_LINHAS:
        print(f"\nAVISO: abaixo de {META_LINHAS:,} linhas. Amplie o intervalo, por exemplo "
              "--anos 2005 2025.")

    spark.stop()


if __name__ == "__main__":
    main()
