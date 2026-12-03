-- Data warehouse no Supabase (PostgreSQL) - Projeto Queimadas, Parte 2
-- Recorte: dimensões completas, tabelas agregadas completas (2010-2025) e a fato
-- apenas do satélite de referência AQUA_M-T em 2021-2025 (limite do plano gratuito).
-- Os índices ficam em indices.sql: são criados depois da carga (carga mais rápida e
-- permite medir as consultas com e sem índice - experimento E10).

CREATE SCHEMA IF NOT EXISTS dw;

DROP TABLE IF EXISTS dw.fato_focos CASCADE;
DROP TABLE IF EXISTS dw.dim_tempo CASCADE;
DROP TABLE IF EXISTS dw.dim_local CASCADE;
DROP TABLE IF EXISTS dw.dim_satelite CASCADE;
DROP TABLE IF EXISTS dw.dim_bioma CASCADE;
DROP TABLE IF EXISTS dw.agg_mensal_uf CASCADE;
DROP TABLE IF EXISTS dw.agg_anual_uf_taxa CASCADE;
DROP TABLE IF EXISTS dw.agg_bioma_mes CASCADE;
DROP TABLE IF EXISTS dw.agg_satelite_ano CASCADE;

CREATE TABLE dw.dim_tempo (
    sk_tempo        integer PRIMARY KEY,
    data            date NOT NULL,
    ano             smallint NOT NULL,
    trimestre       smallint,
    mes             smallint NOT NULL,
    nome_mes        text,
    dia             smallint,
    dia_semana      smallint,
    nome_dia_semana text,
    periodo_seco    boolean
);

CREATE TABLE dw.dim_local (
    sk_local        integer PRIMARY KEY,
    municipio       text NOT NULL,
    municipio_chave text NOT NULL,
    uf_sigla        char(2) NOT NULL,
    uf_nome         text,
    codigo_uf       char(2),
    regiao          text
);

CREATE TABLE dw.dim_satelite (
    sk_satelite         integer PRIMARY KEY,
    satelite            text NOT NULL,
    sensor              text,
    orbita              text,
    satelite_referencia boolean,
    tem_frp             boolean,
    frp_disponivel_pct  real
);

CREATE TABLE dw.dim_bioma (
    sk_bioma integer PRIMARY KEY,
    bioma    text NOT NULL
);

CREATE TABLE dw.fato_focos (
    sk_tempo              integer  NOT NULL REFERENCES dw.dim_tempo,
    sk_local              integer  NOT NULL REFERENCES dw.dim_local,
    sk_satelite           integer  NOT NULL REFERENCES dw.dim_satelite,
    sk_bioma              integer  NOT NULL REFERENCES dw.dim_bioma,
    hora                  smallint,
    latitude              real,
    longitude             real,
    qtd_focos             smallint NOT NULL DEFAULT 1,
    frp                   real,
    risco_fogo            real,
    precipitacao          real,
    numero_dias_sem_chuva smallint,
    flag_outlier_frp      boolean,
    ano                   smallint NOT NULL
);

CREATE TABLE dw.agg_mensal_uf (
    ano smallint, mes smallint, uf_sigla char(2), regiao text,
    deteccoes integer, frp_medio real, risco_fogo_medio real
);

CREATE TABLE dw.agg_anual_uf_taxa (
    ano smallint, uf_sigla char(2), deteccoes integer, uf_nome text, regiao text,
    populacao bigint, fonte_populacao text, focos_por_100_mil real
);

CREATE TABLE dw.agg_bioma_mes (
    bioma text, ano smallint, mes smallint, deteccoes integer
);

CREATE TABLE dw.agg_satelite_ano (
    satelite text, sensor text, ano smallint,
    deteccoes integer, frp_ausente integer, frp_ausente_pct real
);
