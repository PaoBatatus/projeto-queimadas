# Projeto Queimadas

Análise das detecções de focos de fogo no Brasil com dados do Programa Queimadas (INPE) e do IBGE. Começa com 11 milhões de linhas (2018–2020) em pandas e DuckDB e termina com **51,2 milhões de linhas (2010–2025)** num cluster com HDFS e Spark, um data warehouse em esquema estrela, dois bancos em nuvem (Supabase e MongoDB Atlas) e um painel em Streamlit.

Projeto da disciplina de Big Data, Partes 1 e 2.

| | |
|---|---|
| **Painel** | https://queimadas-brasil-relatorio.streamlit.app |
| **Relatório final (Partes 1 e 2)** | [`reports/relatorio_final_partes1e2.pdf`](reports/relatorio_final_partes1e2.pdf) |
| **Relatório da Parte 1** | [`reports/relatorio_etapa1_big_data.pdf`](reports/relatorio_etapa1_big_data.pdf) |

![Arquitetura](reports/figuras/arquitetura.png)

## Resumo

| Item | Parte 1 | Parte 2 |
|---|---|---|
| Período | 2018–2020 | 2010–2025 |
| Linhas brutas | 11.109.371 | 51.248.156 |
| Após deduplicação | 11.108.189 | 51.245.747 |
| Processamento | pandas + DuckDB (Colab) | PySpark 3.5.3 sobre HDFS 3.3.6 (Docker) |
| Armazenamento | Parquet por ano | Bronze / Silver / Gold no HDFS |
| CSV × Parquet | 1.187 MiB → 215 MiB (−81,9%) | 5.330 MB → 1.277 MB (−76%) |
| Fonte complementar | IBGE: população estimada por UF | + Censos 2010 e 2022, malha estadual |
| Camada de serviço | — | Supabase (PostgreSQL 17) e MongoDB Atlas (8.0) |
| Consumo | Gráficos no notebook | Painel Streamlit com seletor de fonte |

Principais resultados:

- O pipeline em Spark reproduz exatamente a Parte 1 (9 de 9 medidas idênticas em 2018–2020), e as 10 consultas analíticas devolvem os mesmos números no Spark, no Supabase e no MongoDB.
- A harmonização dos nomes de municípios entre anos uniu 263 municípios grafados de dois jeitos (9,8 milhões de detecções).
- 12 experimentos de desempenho (E1 a E12) em `benchmarks/resultados.csv`, com uma linha por execução.

## Perguntas de pesquisa

As comparações usam o satélite de referência AQUA_M-T, como recomenda o INPE. Uma detecção por satélite não equivale necessariamente a um incêndio único.

| Nº | Pergunta |
|---|---|
| Q1 | Como variam mensalmente as detecções do satélite de referência? |
| Q2 | Quais 10 UFs tiveram mais detecções? |
| Q3 | Quais 3 UFs têm mais detecções por 100 mil habitantes em cada ano? |
| Q4 | Em que mês cada bioma atinge o pico? |
| Q5 | Como as detecções e a disponibilidade de FRP variam entre satélites? |
| Q6 | Como mudou o ranking das 5 UFs com mais detecções, ano a ano? |
| Q7 | Qual a tendência anual por região? |
| Q8 | Quais 20 municípios tiveram mais detecções em 2024? |
| Q9 | Que fração das detecções de cada bioma ocorre no período seco (jul–out)? |
| Q10 | Quais UFs ficaram mais acima da própria média 2010–2023 em 2024? |

Q1 a Q5 vêm da Parte 1; Q6 a Q10 só são possíveis com a série de 16 anos.

## Estrutura do repositório

```
projeto-queimadas/
├── app/
│   ├── streamlit_app.py        painel (3 abas, seletor Supabase/MongoDB, 3 filtros)
│   ├── br_uf.geojson           malha simplificada das UFs (gerada pelo notebook 06)
│   ├── requirements.txt        dependências do painel
│   └── secrets.toml.exemplo    modelo dos secrets (sem senhas reais)
├── benchmarks/
│   ├── registro.py             protocolo: 6 execuções, mediana e desvio, métricas do Spark
│   ├── carga_pandas.py         carga do E1 em pandas (roda em subprocesso)
│   ├── carga_spark_local.py    carga do E1 em Spark local (roda em subprocesso)
│   ├── resultados.csv          uma linha por execução (E1 a E12)
│   └── resumo.csv              mediana e desvio por configuração
├── data/                       vazio no GitHub; recriado pelos scripts
├── docker/
│   ├── hadoop.env              configuração do HDFS e do YARN
│   ├── spark/                  imagem única do Spark e do JupyterLab
│   └── wslconfig.exemplo       memória do WSL 2 (Windows)
├── docs/
│   ├── dicionario_dados.csv    dicionário da base original (Parte 1)
│   ├── metadados_coleta.csv    coleta da Parte 1
│   ├── metadados_ingestao.csv  manifesto da Bronze (2010-2025)
│   ├── log_limpeza.csv         log de limpeza da Parte 1
│   └── log_limpeza_parte2.csv  log de limpeza da Silver
├── hdfs/
│   ├── ingestao_bronze.py      download dos ZIPs do INPE e do IBGE e envio ao HDFS
│   ├── fsck.txt                blocos e replicação da Bronze
│   └── dfsadmin_report.txt     DataNodes e capacidade
├── mongodb/
│   └── pipelines.py            as 10 consultas como pipelines de agregação + índices
├── notebooks/
│   ├── analise_queimadas.ipynb Parte 1 (Colab)
│   ├── 01_ingestao.ipynb       ambiente e Bronze
│   ├── 02_silver.ipynb         limpeza em PySpark, validação contra a Parte 1, E4 e E5
│   ├── 03_gold.ipynb           esquema estrela, agregadas e 10 consultas
│   ├── 04_supabase_mongodb.ipynb  carga em nuvem, validação cruzada, E9 a E12
│   ├── 05_benchmarks.ipynb     E1 a E3 e E6 a E8 e gráficos de desempenho
│   └── 06_visualizacoes.ipynb  6 gráficos analíticos e mapa interativo
├── reports/
│   ├── relatorio_final_partes1e2.pdf
│   ├── relatorio_etapa1_big_data.pdf
│   └── figuras/                figuras analíticas, de desempenho e do painel
├── spark/
│   ├── silver.py               regras da Silver
│   └── gold.py                 dimensões, fato, agregadas e catálogo
├── src/
│   ├── coleta.py               coleta da Parte 1
│   └── nuvem.py                conexões, carga e validação cruzada (Supabase e MongoDB)
├── supabase/
│   ├── schema.sql              schema dw (dimensões, fato, agregadas)
│   ├── indices.sql             índices (criados depois da carga)
│   ├── remover_indices.sql     usado no E10 (sem índice)
│   ├── views.sql               visões materializadas
│   └── consultas.sql           as 10 consultas em PostgreSQL
├── warehouse/
│   ├── consultas_sparksql.sql  as 10 consultas em Spark SQL
│   ├── modelo_dimensional.dbml diagrama do esquema estrela (dbdiagram.io)
│   ├── dicionario_gold.csv     dicionário da Gold
│   └── resultados_consultas/   resultado de cada consulta e validação cruzada
├── docker-compose.yml
├── .env.example                modelo das credenciais (o .env real não é versionado)
├── requirements.txt            dependências da Parte 1
└── README.md
```

## Como reproduzir

### Parte 1 (Google Colab)

1. Abra `notebooks/analise_queimadas.ipynb` pelo botão **Open in Colab**.
2. Na primeira célula, ajuste `PROJETO` para a sua pasta do Google Drive (padrão `/content/drive/MyDrive/projeto-queimadas`).
3. **Ambiente de execução → Executar tudo.** O notebook baixa os dados (via `src/coleta.py`), converte para Parquet, faz a EDA com DuckDB, aplica a limpeza, integra a população do IBGE e gera os gráficos.

### Parte 2 (cluster local em Docker)

**Requisitos:** Windows 10/11 com WSL 2 (ou Linux/macOS), 16 GB de RAM, cerca de 30 GB livres em disco e Docker Desktop.

**1. Preparar o Docker (Windows).** Copie `docker/wslconfig.exemplo` para `C:\Users\<usuario>\.wslconfig`, rode `wsl --shutdown` e abra o Docker Desktop. Se o disco C for pequeno, mude o disco do Docker em *Settings → Resources → Disk image location*.

**2. Subir o cluster.**

```bash
git clone https://github.com/PaoBatatus/projeto-queimadas.git
cd projeto-queimadas
docker compose up -d --build
docker compose ps        # 9 contêineres "Up"
```

| Serviço | Endereço |
|---|---|
| HDFS (NameNode) | http://localhost:9870 |
| YARN | http://localhost:8088 |
| Spark master | http://localhost:8080 |
| Spark UI do job ativo | http://localhost:4040 |
| JupyterLab | http://localhost:8888 |

Cluster: 1 NameNode + 2 DataNodes (replicação 2, bloco de 128 MB), 1 ResourceManager + 1 NodeManager, Spark 3.5.3 standalone com 1 master + 2 workers (2 núcleos e 2,5 GB cada), JupyterLab como driver.

**3. Credenciais.** Copie `.env.example` para `.env` e preencha `SUPABASE_DB_URL`, `MONGODB_URI` e `PAINEL_PG_SENHA`. Use senhas só com letras e números (símbolos quebram a URL). O `.env` está no `.gitignore`.

**4. Rodar os notebooks em ordem** no JupyterLab. Desligue o kernel do notebook anterior antes de abrir o próximo, porque cada sessão Spark ocupa todos os núcleos do cluster.

| Notebook | O que faz | Tempo aproximado |
|---|---|---|
| `01_ingestao` | Baixa 2010–2025 do INPE e o IBGE, grava a Bronze e lê o `fsck` | 10 min |
| `02_silver` | Limpeza em PySpark, população com Censos, validação contra a Parte 1; seção 9: E4 e E5 | 15 min + 25 min |
| `03_gold` | Dimensões, fato, harmonização de municípios, agregadas, 10 consultas | 5 min |
| `04_supabase_mongodb` | Recorte AQUA_M-T 2023–2025, carga nos dois bancos, E9 a E12, validação cruzada | 20 min |
| `05_benchmarks` | E1 a E3, E6 a E8 e os gráficos de desempenho | 60 min |
| `06_visualizacoes` | Gráficos analíticos, mapa interativo e `app/br_uf.geojson` | 5 min |

A ingestão também roda pelo terminal: `docker compose exec jupyter python3 hdfs/ingestao_bronze.py`.

**5. Parar e voltar.** `docker compose stop` desliga o cluster mantendo os dados do HDFS; `docker compose start` religa. **Não use `docker compose down`**, que apaga os contêineres e, com eles, os dados.

### Painel Streamlit

O painel lê o Supabase ou o MongoDB Atlas com usuários **somente leitura**:

- **Supabase:** o usuário `painel_leitura` é criado pelo notebook 04 com a senha de `PAINEL_PG_SENHA`.
- **MongoDB Atlas:** crie em *Database Access* um usuário com o papel *Only read any database* e libere `0.0.0.0/0` em *Network Access*.

Para rodar localmente, copie `app/secrets.toml.exemplo` para `.streamlit/secrets.toml`, preencha e rode:

```bash
pip install -r app/requirements.txt
streamlit run app/streamlit_app.py
```

Para publicar no Streamlit Community Cloud: *Create app* → repositório `PaoBatatus/projeto-queimadas`, branch `main`, arquivo `app/streamlit_app.py`; em *Advanced settings → Secrets*, cole o conteúdo do `secrets.toml`.

O Supabase gratuito pausa após 7 dias sem uso: abra o painel na véspera de uma apresentação.

## Arquitetura de dados

| Camada | Caminho no HDFS | Conteúdo |
|---|---|---|
| Bronze | `/datalake/bronze/queimadas/ano=AAAA/` | ZIPs originais do INPE, sem alteração |
| | `/datalake/bronze/queimadas_csv/ano=AAAA/` | CSV de cada ano, só descompactado (o Spark não lê ZIP) |
| | `/datalake/bronze/ibge/` | população (SIDRA 6579, Censos 2010 e 2022) e malha 2020 |
| Silver | `/datalake/silver/focos/ano=AAAA/` | 51.245.747 linhas limpas, Parquet Snappy |
| | `/datalake/silver/populacao_uf/` | população por UF e ano (2010–2025) |
| Gold | `/datalake/gold/` | esquema estrela e tabelas agregadas |

### Modelo dimensional

![Esquema estrela](reports/figuras/estrela.png)

- **Fato `fato_focos`:** uma linha por detecção (51.245.747). `qtd_focos` é aditiva; FRP, risco de fogo, precipitação e dias sem chuva são não aditivas.
- **Dimensões:** `dim_tempo` (calendário diário), `dim_local` (5.572 municípios, UF, região), `dim_satelite` (sensor, órbita, cobertura de FRP), `dim_bioma`.
- **Agregadas:** `agg_mensal_uf`, `agg_anual_uf_taxa` (com população e taxa por 100 mil hab.), `agg_bioma_mes`, `agg_satelite_ano`.
- Diagrama editável em `warehouse/modelo_dimensional.dbml` (colar em dbdiagram.io) e dicionário em `warehouse/dicionario_gold.csv`.

### Camada de serviço

Os dois bancos recebem o mesmo recorte: dimensões e agregadas completas e a fato do **AQUA_M-T em 2023–2025** (604.593 detecções). O recorte 2021–2025 estourou a cota de 512 MB do MongoDB Atlas gratuito ao criar os índices. Essa falha está registrada no relatório.

| | Supabase (PostgreSQL 17) | MongoDB Atlas (8.0) |
|---|---|---|
| Região | AWS us-east-1 | AWS São Paulo (sa-east-1) |
| Modelo | Estrela com PK/FK, índices e visões materializadas | Documentos com dimensões embutidas; população referenciada |
| Tamanho | 69,1 MB (fato com índices); 83 MB no banco | 206,5 MB de dados (41 MB comprimidos) + 28,4 MB de índices |
| Consultas | `supabase/consultas.sql` | `mongodb/pipelines.py` |

## Testes de desempenho

Protocolo: 6 execuções por configuração; a primeira (aquecimento) fica fora; mediana e desvio-padrão das outras 5. Falhas são registradas como resultado.

| Exp. | Comparação | Notebook |
|---|---|---|
| E1 | pandas × Spark local × Spark no cluster (10% a 100% dos dados) | 05 |
| E2 | Speedup com 1, 2 e 4 executores | 05 |
| E3 | CSV × Parquet Snappy × Parquet gzip (tamanho e leitura) | 05 |
| E4 | Schema explícito × inferSchema | 02 |
| E5 | Broadcast × sort-merge join | 02 |
| E6 | Filtro por ano com e sem particionamento | 05 |
| E7 | Mesmas perguntas na Silver × na Gold | 05 |
| E8 | Com e sem cache | 05 |
| E9 | Spark SQL × Supabase × MongoDB (mesmo recorte) | 04 |
| E10 | Com e sem índices | 04 |
| E11 | Agregado pronto × consulta sobre a fato | 04 |
| E12 | Tempo de carga nos bancos em nuvem | 04 |

Resultados em `benchmarks/resultados.csv` (bruto) e `benchmarks/resumo.csv` (medianas); gráficos em `reports/figuras/p*.png`; interpretação na seção 8 do relatório.

## Fontes de dados e uso

| Fonte | Conteúdo | Endereço |
|---|---|---|
| INPE, Programa Queimadas | Focos anuais do Brasil, todos os satélites (CSV em ZIP) | https://dataserver-coids.inpe.br/queimadas/queimadas/focos/csv/anual/Brasil_todos_sats/ |
| INPE, dados abertos | Descrição dos produtos | https://data.inpe.br/queimadas/dados-abertos/ |
| INPE, perguntas frequentes | Atributos e satélite de referência | https://data.inpe.br/queimadas/faq/ |
| IBGE, SIDRA 6579 / 202 / 4709 | População estimada por UF; Censos 2010 e 2022 | https://sidra.ibge.gov.br/ |
| IBGE, malha estadual 2020 | Arquivo BR_UF_2020 | https://geoftp.ibge.gov.br/organizacao_do_territorio/malhas_territoriais/malhas_municipais/municipio_2020/Brasil/BR/ |

**Licença e uso:** os dados do INPE e do IBGE são públicos e distribuídos gratuitamente pelos portais oficiais. A página de dados abertos do Programa Queimadas não indicava licença específica na data de acesso (novembro de 2026). A fonte é citada em todos os gráficos e nos relatórios.

## Principais decisões de limpeza

| Problema | Decisão | Parte 1 (2018–2020) | Parte 2 (2010–2025) |
|---|---|---|---|
| Duplicatas exatas | Removidas | 1.182 | 2.409 |
| -999 em dias sem chuva | Convertido em nulo | 75.915 | 399.679 |
| -999 em risco de fogo | Convertido em nulo | 144.672 | 489.531 |
| FRP ausente (estrutural, por sensor) | Mantido sem imputação | 5.952.753 (53,6%) | 20.578.009 (40,2%) |
| Bioma ausente | Mantido nulo | 74 | 150 |
| Outliers de FRP (IQR) | Mantidos; na Parte 2, marcados por satélite | 0 removidas | 2.986.523 marcadas |
| Municípios com duas grafias | Chave harmonizada (Gold) | — | 263 municípios |
| População de 2010, 2022 e 2023 | Censos 2010 e 2022; 2023 interpolado | — | 81 combinações UF-ano |

Detalhes em `docs/log_limpeza.csv` e `docs/log_limpeza_parte2.csv`.

## Limitações

- Detecção não é incêndio; o volume total cresce também com a entrada de novos satélites (NOAA-21, GOES-19).
- O cluster roda num só computador: os DataNodes e os workers dividem disco e CPU, o que limita o speedup e faz a replicação demonstrar o mecanismo sem proteger contra falha física.
- Os planos gratuitos limitam o recorte publicado na nuvem (2023–2025), e o Supabase em us-east-1 tem cerca de 148 ms de latência a partir do Brasil.
