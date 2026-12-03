"""Painel do Projeto Queimadas (Parte 2).

Lê o data warehouse publicado no Supabase (PostgreSQL) ou no MongoDB Atlas, à escolha
do usuário. Os filtros são aplicados dentro do banco (WHERE / $match), nunca depois de
trazer os dados. Abaixo de cada gráfico aparece a fonte e o tempo da consulta.

Credenciais em .streamlit/secrets.toml (local) ou em Settings -> Secrets (Streamlit Cloud):

    [supabase]
    url = "postgresql://painel_leitura.<id>:<senha>@aws-0-sa-east-1.pooler.supabase.com:5432/postgres"

    [mongodb]
    uri = "mongodb+srv://<usuario_leitura>:<senha>@<cluster>.mongodb.net/"
"""

import json
import time
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

RAIZ = Path(__file__).resolve().parent
ANOS_FATO = (2023, 2025)      # recorte da fato publicado na nuvem (AQUA_M-T)
UFS = ["AC", "AL", "AM", "AP", "BA", "CE", "DF", "ES", "GO", "MA", "MG", "MS", "MT", "PA", "PB", "PE",
       "PI", "PR", "RJ", "RN", "RO", "RR", "RS", "SC", "SE", "SP", "TO"]
BIOMAS = ["Amazônia", "Caatinga", "Cerrado", "Mata Atlântica", "Pampa", "Pantanal", "Não informado"]
MESES = ["jan", "fev", "mar", "abr", "mai", "jun", "jul", "ago", "set", "out", "nov", "dez"]
COR = "#B4462F"

st.set_page_config(page_title="Queimadas no Brasil", page_icon="🔥", layout="wide")


# ---------------------------------------------------------------------------
# Conexões (uma por sessão do servidor)
# ---------------------------------------------------------------------------
@st.cache_resource
def conexao_pg():
    import psycopg
    return psycopg.connect(st.secrets["supabase"]["url"], autocommit=True, prepare_threshold=None,
                           connect_timeout=20)


@st.cache_resource
def conexao_mongo():
    from pymongo import MongoClient
    return MongoClient(st.secrets["mongodb"]["uri"], serverSelectionTimeoutMS=20_000)["dw_queimadas"]


def consultar_pg(sql: str, params: tuple) -> pd.DataFrame:
    conn = conexao_pg()
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            linhas, cols = cur.fetchall(), [d.name for d in cur.description]
    except Exception:
        conexao_pg.clear()                       # conexão caiu: reabre na próxima tentativa
        raise
    df = pd.DataFrame(linhas, columns=cols)
    for c in df.columns:                         # numeric do PostgreSQL chega como Decimal
        if df[c].dtype == object and len(df) and not isinstance(df[c].iloc[0], str):
            try:
                df[c] = pd.to_numeric(df[c])
            except (TypeError, ValueError):
                pass
    return df


def consultar_mongo(colecao: str, pipeline: list) -> pd.DataFrame:
    return pd.DataFrame(list(conexao_mongo()[colecao].aggregate(pipeline)))


# ---------------------------------------------------------------------------
# Consultas (filtros empurrados para o banco)
# ---------------------------------------------------------------------------
FILTRO_SQL = """f.ano BETWEEN %s AND %s AND l.uf_sigla = ANY(%s) AND b.bioma = ANY(%s)"""
JUNCOES_SQL = """FROM dw.fato_focos f
                 JOIN dw.dim_tempo t ON f.sk_tempo = t.sk_tempo
                 JOIN dw.dim_local l ON f.sk_local = l.sk_local
                 JOIN dw.dim_bioma b ON f.sk_bioma = b.sk_bioma"""


def _match(anos, ufs, biomas):
    return {"$match": {"tempo.ano": {"$gte": anos[0], "$lte": anos[1]},
                       "local.uf": {"$in": list(ufs)}, "bioma": {"$in": list(biomas)}}}


@st.cache_data(ttl=600, show_spinner=False)
def resumo(fonte, anos, ufs, biomas):
    inicio = time.perf_counter()
    if fonte == "Supabase":
        df = consultar_pg(f"""SELECT SUM(f.qtd_focos) AS deteccoes, AVG(f.frp) AS frp_medio,
                                     COUNT(DISTINCT f.sk_local) AS municipios
                              {JUNCOES_SQL} WHERE {FILTRO_SQL}""", (anos[0], anos[1], list(ufs), list(biomas)))
    else:
        df = consultar_mongo("focos", [_match(anos, ufs, biomas),
                                       {"$group": {"_id": None, "deteccoes": {"$sum": 1},
                                                   "frp_medio": {"$avg": "$medidas.frp"},
                                                   "municipios": {"$addToSet": {"m": "$local.municipio", "u": "$local.uf"}}}},
                                       {"$project": {"_id": 0, "deteccoes": 1, "frp_medio": 1,
                                                     "municipios": {"$size": "$municipios"}}}])
    return df, time.perf_counter() - inicio


@st.cache_data(ttl=600, show_spinner=False)
def serie_mensal(fonte, anos, ufs, biomas):
    inicio = time.perf_counter()
    if fonte == "Supabase":
        df = consultar_pg(f"""SELECT t.ano, t.mes, SUM(f.qtd_focos) AS deteccoes {JUNCOES_SQL}
                              WHERE {FILTRO_SQL} GROUP BY t.ano, t.mes ORDER BY t.ano, t.mes""",
                          (anos[0], anos[1], list(ufs), list(biomas)))
    else:
        df = consultar_mongo("focos", [_match(anos, ufs, biomas),
                                       {"$group": {"_id": {"ano": "$tempo.ano", "mes": "$tempo.mes"}, "deteccoes": {"$sum": 1}}},
                                       {"$project": {"_id": 0, "ano": "$_id.ano", "mes": "$_id.mes", "deteccoes": 1}},
                                       {"$sort": {"ano": 1, "mes": 1}}])
    return df, time.perf_counter() - inicio


@st.cache_data(ttl=600, show_spinner=False)
def por_uf(fonte, anos, ufs, biomas):
    inicio = time.perf_counter()
    if fonte == "Supabase":
        df = consultar_pg(f"""SELECT l.uf_sigla, SUM(f.qtd_focos) AS deteccoes {JUNCOES_SQL}
                              WHERE {FILTRO_SQL} GROUP BY l.uf_sigla ORDER BY deteccoes DESC""",
                          (anos[0], anos[1], list(ufs), list(biomas)))
    else:
        df = consultar_mongo("focos", [_match(anos, ufs, biomas),
                                       {"$group": {"_id": "$local.uf", "deteccoes": {"$sum": 1}}},
                                       {"$project": {"_id": 0, "uf_sigla": "$_id", "deteccoes": 1}},
                                       {"$sort": {"deteccoes": -1}}])
    return df, time.perf_counter() - inicio


@st.cache_data(ttl=600, show_spinner=False)
def taxa_uf(fonte, anos, ufs):
    """Taxa média anual por 100 mil habitantes (tabela agregada completa, 2010-2025)."""
    inicio = time.perf_counter()
    if fonte == "Supabase":
        df = consultar_pg("""SELECT ano, uf_sigla, uf_nome, deteccoes, populacao FROM dw.agg_anual_uf_taxa
                             WHERE ano BETWEEN %s AND %s AND uf_sigla = ANY(%s)""", (anos[0], anos[1], list(ufs)))
    else:
        df = pd.DataFrame(list(conexao_mongo()["agg_anual_uf_taxa"].find(
            {"ano": {"$gte": anos[0], "$lte": anos[1]}, "uf_sigla": {"$in": list(ufs)}},
            {"_id": 0, "ano": 1, "uf_sigla": 1, "uf_nome": 1, "deteccoes": 1, "populacao": 1})))
    if len(df):
        df = (df.groupby(["uf_sigla", "uf_nome"], as_index=False)
                .agg(deteccoes=("deteccoes", "sum"), populacao=("populacao", "mean"), anos=("ano", "nunique")))
        df["focos_por_100_mil"] = (df["deteccoes"] / df["anos"] / df["populacao"] * 1e5).round(1)
    return df, time.perf_counter() - inicio


@st.cache_data
def geojson_ufs():
    return json.loads((RAIZ / "br_uf.geojson").read_text(encoding="utf-8"))


def legenda(fonte, segundos):
    st.caption(f"Fonte: {fonte} · consulta em {segundos:.2f} s")


# ---------------------------------------------------------------------------
# Interface
# ---------------------------------------------------------------------------
st.title("Focos de queimadas no Brasil")
st.markdown("Detecções do satélite de referência **AQUA_M-T** (INPE, Programa Queimadas), "
            "publicadas num data warehouse no Supabase e no MongoDB Atlas.")

with st.sidebar:
    st.header("Fonte de dados")
    fonte = st.radio("Banco consultado", ["Supabase", "MongoDB Atlas"],
                     help="As duas fontes têm os mesmos dados; os tempos mostram a diferença de desempenho.")
    st.header("Filtros")
    anos = st.slider("Período", ANOS_FATO[0], ANOS_FATO[1], ANOS_FATO)
    ufs = st.multiselect("UFs", UFS, default=UFS)
    biomas = st.multiselect("Biomas", BIOMAS, default=BIOMAS)
    st.caption("Recorte publicado: AQUA_M-T, 2023–2025. A taxa por habitante usa a tabela agregada completa.")

if not ufs or not biomas:
    st.warning("Selecione pelo menos uma UF e um bioma.")
    st.stop()

ufs, biomas = tuple(sorted(ufs)), tuple(sorted(biomas))
aba_geral, aba_analises, aba_desempenho = st.tabs(["Visão geral", "Análises", "Desempenho"])

try:
    with aba_geral:
        r, t_r = resumo(fonte, anos, ufs, biomas)
        u, t_u = por_uf(fonte, anos, ufs, biomas)
        s, t_s = serie_mensal(fonte, anos, ufs, biomas)
        total = int(r["deteccoes"].iloc[0] or 0) if len(r) else 0
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Detecções", f"{total:,}".replace(",", "."))
        c2.metric("UF com mais detecções", u["uf_sigla"].iloc[0] if len(u) else "-")
        if len(s):
            pico = s.loc[s["deteccoes"].idxmax()]
            c3.metric("Mês de pico", f"{MESES[int(pico['mes']) - 1]}/{int(pico['ano'])}")
        frp = r["frp_medio"].iloc[0] if len(r) else None
        c4.metric("FRP médio (MW)", f"{float(frp):.1f}" if frp is not None and pd.notna(frp) else "-")
        legenda(fonte, t_r + t_u + t_s)

        if len(s):
            s["periodo"] = pd.to_datetime(dict(year=s["ano"], month=s["mes"], day=1))
            fig = px.area(s, x="periodo", y="deteccoes", labels={"periodo": "", "deteccoes": "Detecções por mês"},
                          color_discrete_sequence=[COR])
            fig.update_layout(margin=dict(l=0, r=0, t=10, b=0), height=320)
            st.plotly_chart(fig, width="stretch")
            legenda(fonte, t_s)

    with aba_analises:
        col_mapa, col_rank = st.columns([3, 2])
        with col_mapa:
            st.subheader("Detecções por 100 mil habitantes (média anual)")
            tx, t_tx = taxa_uf(fonte, anos, ufs)
            if len(tx):
                fig = px.choropleth(tx, geojson=geojson_ufs(), locations="uf_sigla", featureidkey="properties.uf",
                                    color="focos_por_100_mil", color_continuous_scale="YlOrRd",
                                    hover_name="uf_nome", labels={"focos_por_100_mil": "por 100 mil hab."})
                fig.update_geos(fitbounds="locations", visible=False)
                fig.update_layout(margin=dict(l=0, r=0, t=0, b=0), height=460)
                st.plotly_chart(fig, width="stretch")
            legenda(fonte, t_tx)
            st.caption("Taxa = detecções do AQUA_M-T ÷ população estimada (IBGE) × 100.000. O filtro de bioma não se aplica aqui.")
        with col_rank:
            st.subheader("Ranking de UFs")
            if len(u):
                fig = px.bar(u.head(15).iloc[::-1], x="deteccoes", y="uf_sigla", orientation="h",
                             labels={"deteccoes": "Detecções", "uf_sigla": ""}, color_discrete_sequence=[COR])
                fig.update_layout(margin=dict(l=0, r=0, t=10, b=0), height=460)
                st.plotly_chart(fig, width="stretch")
            legenda(fonte, t_u)

        st.subheader("Sazonalidade: detecções por mês em cada ano")
        if len(s):
            piv = s.pivot(index="ano", columns="mes", values="deteccoes").reindex(columns=range(1, 13))
            fig = px.imshow(piv, labels=dict(x="Mês", y="Ano", color="Detecções"), x=MESES,
                            y=[str(a) for a in piv.index], color_continuous_scale="YlOrRd", aspect="auto")
            fig.update_layout(margin=dict(l=0, r=0, t=10, b=0), height=280)
            st.plotly_chart(fig, width="stretch")
            legenda(fonte, t_s)

except Exception as erro:
    import re, sys, traceback
    detalhe = re.sub(r"://[^@\s]+@", "://***@", str(erro))[:400]     # nunca mostra usuário:senha
    print(f"ERRO ao consultar {fonte}: {type(erro).__name__}: {detalhe}", file=sys.stderr)
    traceback.print_exc()
    st.error(f"Não foi possível consultar {fonte}: {type(erro).__name__}. Tente a outra fonte ou recarregue a página.")
    with st.expander("Detalhe técnico do erro"):
        st.code(detalhe or "(sem mensagem)")
    st.stop()

with aba_desempenho:
    st.subheader("Resultados dos testes de desempenho")
    arquivo = RAIZ.parent / "benchmarks" / "resultados.csv"
    if not arquivo.exists():
        st.info("benchmarks/resultados.csv não encontrado.")
    else:
        b = pd.read_csv(arquivo)
        b = b[(b["observacao"].fillna("") != "aquecimento") & pd.to_numeric(b["tempo_s"], errors="coerce").notna()]
        b["tempo_s"] = b["tempo_s"].astype(float)

        e9 = b[(b["experimento"] == "E9") | ((b["experimento"] == "E10") & (b["formato"] == "com_indice"))]
        if len(e9):
            g = e9.groupby(["consulta", "tecnologia"], as_index=False)["tempo_s"].median()
            g["ordem"] = g["consulta"].str[1:].astype(int)
            fig = px.bar(g.sort_values("ordem"), x="consulta", y="tempo_s", color="tecnologia", barmode="group",
                         labels={"tempo_s": "Mediana (s)", "consulta": "Consulta", "tecnologia": ""},
                         title="As 10 consultas no mesmo recorte: Spark SQL × Supabase × MongoDB")
            st.plotly_chart(fig, width="stretch")
            st.caption("Supabase e MongoDB incluem a latência de rede até a nuvem; o Spark roda no cluster local.")

        e10 = b[b["experimento"] == "E10"]
        if len(e10):
            g = e10.groupby(["tecnologia", "formato"], as_index=False)["tempo_s"].sum()
            fig = px.bar(g, x="tecnologia", y="tempo_s", color="formato", barmode="group",
                         labels={"tempo_s": "Soma das medianas das 10 consultas (s)", "tecnologia": "", "formato": ""},
                         title="Efeito dos índices")
            st.plotly_chart(fig, width="stretch")

        e1 = b[b["experimento"] == "E1"]
        if len(e1):
            g = e1.groupby(["tecnologia", "fracao_dados"], as_index=False)["tempo_s"].median()
            fig = px.line(g, x="fracao_dados", y="tempo_s", color="tecnologia", markers=True, log_y=True,
                          labels={"fracao_dados": "Fração dos 51 milhões de linhas", "tempo_s": "Mediana (s, log)", "tecnologia": ""},
                          title="pandas × PySpark conforme o volume")
            st.plotly_chart(fig, width="stretch")

        with st.expander("Tabela completa"):
            st.dataframe(b.groupby(["experimento", "tecnologia", "formato", "consulta"], dropna=False)["tempo_s"]
                          .agg(execucoes="count", mediana="median", desvio="std").round(3).reset_index())

st.divider()
st.caption("Projeto Queimadas · Parte 2 · Dados: INPE (Programa Queimadas) e IBGE (SIDRA 6579, Censos 2010 e 2022).")
