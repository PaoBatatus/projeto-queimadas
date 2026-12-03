
# Projeto Queimadas

Análise das detecções de focos de fogo no Brasil entre 2018 e 2020, com dados do Programa Queimadas do INPE integrados às estimativas populacionais do IBGE.

Projeto da disciplina de Big Data. Este repositório contém a **Parte 1** (coleta, análise exploratória, limpeza e visualização) e a **Parte 2**, em andamento (HDFS, Spark, data warehouse, Supabase, MongoDB Atlas e painel Streamlit).

## Resumo

| Item | Valor |
|---|---|
| Fonte principal | INPE, Programa Queimadas: focos anuais do Brasil, todos os satélites |
| Recorte | Brasil, 2018 a 2020 |
| Volume bruto | 11.109.371 linhas, 13 colunas |
| Base tratada | 11.108.189 linhas (1.182 duplicatas exatas removidas) |
| Fonte complementar | IBGE, SIDRA tabela 6579 (população estimada por UF) e malha estadual 2020 |
| CSV × Parquet | 1.186,77 MiB → 214,70 MiB (redução de 81,91%) |

## Perguntas de pesquisa

1. Como variam mensalmente as detecções do satélite AQUA_M-T entre 2018 e 2020?
2. Quais UFs tiveram mais detecções do AQUA_M-T no período?
3. Como a sazonalidade das detecções varia por bioma?
4. Como as detecções e a disponibilidade de FRP variam entre satélites?
5. Quais UFs tiveram mais detecções do AQUA_M-T por 100 mil habitantes?

As comparações temporais e geográficas usam o satélite de referência AQUA_M-T, como recomenda o INPE. Uma detecção por satélite não equivale necessariamente a um incêndio único.

## Estrutura do repositório

```
projeto-queimadas/
├── data/
│   ├── bronze/    dados originais (ZIPs do INPE, JSON do IBGE, Parquet bruto)
│   ├── silver/    dados tratados em Parquet, particionados por ano
│   └── gold/      tabela integrada focos × população por UF e ano
├── docs/
│   ├── dicionario_dados.csv    variáveis, tipos, descrição e domínio
│   ├── metadados_coleta.csv    URL, data, linhas, colunas e tamanho de cada arquivo
│   └── log_limpeza.csv         problema, decisão, justificativa e linhas afetadas
├── notebooks/
│   └── analise_queimadas.ipynb notebook completo (Colab)
├── reports/
│   └── relatorio_etapa1_big_data.pdf
├── src/
│   └── coleta.py               download automatizado dos dados do INPE (Parte 1)
├── docker/                     configuração do cluster (Hadoop, Spark, Jupyter)
├── hdfs/
│   └── ingestao_bronze.py      ingestão 2010-2025 no HDFS (Parte 2)
├── spark/  warehouse/  supabase/  mongodb/  app/  benchmarks/   (Parte 2, em construção)
├── docker-compose.yml
├── .env.example                modelo das credenciais (o .env real não é versionado)
├── requirements.txt
└── README.md
```

As pastas `data/` ficam vazias no GitHub. Os arquivos grandes não são versionados e são recriados pelo script de coleta e pelo notebook.

## Como reproduzir

### Requisitos

- Python 3.10 ou superior
- Cerca de 2 GB livres em disco
- Dependências:

```bash
pip install -r requirements.txt
```

### Opção A: Google Colab (recomendada)

1. Abra o notebook pelo botão **Open in Colab** no topo de `notebooks/analise_queimadas.ipynb`.
2. Na primeira célula, ajuste a variável `PROJETO` para a pasta do seu Google Drive (o padrão é `/content/drive/MyDrive/projeto-queimadas`) e autorize o acesso ao Drive.
3. Execute as células em ordem (**Ambiente de execução → Executar tudo**). O notebook:
   1. baixa os ZIPs anuais do INPE para `data/bronze`;
   2. executa `src/coleta.py` e gera `docs/metadados_coleta.csv`;
   3. converte os CSVs para Parquet particionado por ano e compara tamanho e tempo de leitura;
   4. faz a análise exploratória com DuckDB;
   5. aplica a limpeza, grava a base tratada em `data/silver/focos_tratados` e gera `docs/log_limpeza.csv`;
   6. baixa a população por UF da API do SIDRA e a malha estadual do IBGE;
   7. integra as fontes e grava `data/gold/focos_pop_uf_2018_2020.csv` e `.parquet`;
   8. gera todas as visualizações, incluindo o mapa coroplético e o gráfico antes × depois da limpeza.

### Opção B: só a coleta, localmente

```bash
git clone https://github.com/PaoBatatus/projeto-queimadas.git
cd projeto-queimadas
pip install -r requirements.txt
python src/coleta.py
```

O script baixa os três ZIPs para `data/bronze/`, tenta de novo até 3 vezes em caso de falha, reaproveita arquivos já baixados e grava os metadados em `docs/metadados_coleta.csv`.

## Fontes de dados e uso

| Fonte | Conteúdo | Endereço |
|---|---|---|
| INPE, Programa Queimadas | Focos anuais do Brasil, todos os satélites (CSV em ZIP) | https://dataserver-coids.inpe.br/queimadas/queimadas/focos/csv/anual/Brasil_todos_sats/ |
| INPE, dados abertos | Descrição dos produtos | https://data.inpe.br/queimadas/dados-abertos/ |
| INPE, perguntas frequentes | Atributos e satélite de referência | https://data.inpe.br/queimadas/faq/ |
| IBGE, SIDRA tabela 6579 | População residente estimada por UF (variável 9324) | https://sidra.ibge.gov.br/tabela/6579 |
| IBGE, malha estadual 2020 | Arquivo BR_UF_2020 | https://geoftp.ibge.gov.br/organizacao_do_territorio/malhas_territoriais/malhas_municipais/municipio_2020/Brasil/BR/ |

**Licença e uso:** os dados do INPE e do IBGE são públicos e distribuídos gratuitamente pelos portais oficiais. A página de dados abertos do Programa Queimadas não indicava licença específica na data de acesso (novembro de 2026). Este projeto cita a fonte em todos os gráficos e no relatório. Os dados do IBGE seguem a política de dados abertos do governo federal.

## Principais decisões de limpeza

| Problema | Decisão | Linhas afetadas |
|---|---|---|
| Duplicatas exatas | Removidas | 1.182 |
| -999 em `numero_dias_sem_chuva` | Convertido em ausente | 75.915 |
| -999 em `risco_fogo` | Convertido em ausente | 144.672 |
| FRP ausente (varia por satélite) | Mantido sem imputação | 5.952.753 |
| Bioma ausente | Mantido como ausente | 74 |
| Outliers pelo IQR | Mantidos (não comprovam erro) | 0 removidas |

Detalhes em `docs/log_limpeza.csv`.

## Dificuldades encontradas na fonte

- Arquivos grandes (1,19 GB de CSV descompactado), lidos em blocos para não estourar a memória.
- Tipo de `numero_dias_sem_chuva` inconsistente entre partes do arquivo (inteiro em umas, decimal em outras).
- Códigos -999 usados como valor inválido em três variáveis numéricas.
- FRP ausente em cerca de 53,6% dos registros, dependendo do satélite.
- 18 satélites com sensores diferentes, o que exigiu fixar o AQUA_M-T para comparações.

## Parte 2: ambiente Hadoop + Spark (em andamento)

O cluster roda localmente em Docker: HDFS com 1 NameNode e 2 DataNodes (replicação 2), YARN com 1 ResourceManager e 1 NodeManager, Spark 3.5.3 standalone com 1 master e 2 workers (2 núcleos e 2,5 GB cada) e um JupyterLab que atua como driver.

| Componente | Versão | Interface |
|---|---|---|
| Hadoop (HDFS + YARN) | 3.3.6 (`apache/hadoop:3.3.6`) | http://localhost:9870 (HDFS), http://localhost:8088 (YARN) |
| Spark | 3.5.3, Java 17, Python 3 | http://localhost:8080 (master), http://localhost:4040 (job ativo) |
| JupyterLab | 4.2 | http://localhost:8888 |

### Subir o ambiente (Windows)

1. Instale o Docker Desktop com WSL 2 e copie `docker/wslconfig.exemplo` para `C:\Users\<usuario>\.wslconfig` (dá 12 GB ao WSL). Rode `wsl --shutdown` e abra o Docker Desktop.
2. Na pasta do projeto: `docker compose up -d --build` (a primeira vez baixa as imagens e leva alguns minutos).
3. Ingestão da Bronze (INPE 2010–2025 + IBGE): `docker compose exec jupyter python hdfs/ingestao_bronze.py`, ou o notebook `notebooks/01_ingestao.ipynb`.
4. Blocos e replicação: `docker compose exec namenode hdfs fsck /datalake/bronze -files -blocks -locations`.
5. Para parar sem perder os dados do HDFS: `docker compose stop` (e `docker compose start` para voltar). **Não use `docker compose down`**, que apaga os contêineres e os dados.

| Camada | Caminho no HDFS |
|---|---|
| Bronze | `/datalake/bronze/queimadas/ano=AAAA/` (ZIPs originais), `/datalake/bronze/queimadas_csv/ano=AAAA/`, `/datalake/bronze/ibge/` |
| Silver | `/datalake/silver/` (próxima etapa) |
| Gold | `/datalake/gold/` (próxima etapa) |

## Relatório

O relatório da Parte 1 está em `reports/relatorio_etapa1_big_data.pdf`.
