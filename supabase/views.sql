-- Visões materializadas sobre o recorte da fato (equivalentes às agregadas da Gold)
DROP MATERIALIZED VIEW IF EXISTS dw.mv_mensal_uf, dw.mv_anual_uf, dw.mv_bioma_mes, dw.mv_satelite_ano;

CREATE MATERIALIZED VIEW dw.mv_mensal_uf AS
SELECT t.ano, t.mes, l.uf_sigla, l.regiao, SUM(f.qtd_focos)::int AS deteccoes,
       AVG(f.frp)::real AS frp_medio
FROM dw.fato_focos f
JOIN dw.dim_tempo t ON f.sk_tempo = t.sk_tempo
JOIN dw.dim_local l ON f.sk_local = l.sk_local
GROUP BY t.ano, t.mes, l.uf_sigla, l.regiao;

CREATE MATERIALIZED VIEW dw.mv_anual_uf AS
SELECT t.ano, l.uf_sigla, l.regiao, SUM(f.qtd_focos)::int AS deteccoes
FROM dw.fato_focos f
JOIN dw.dim_tempo t ON f.sk_tempo = t.sk_tempo
JOIN dw.dim_local l ON f.sk_local = l.sk_local
GROUP BY t.ano, l.uf_sigla, l.regiao;

CREATE MATERIALIZED VIEW dw.mv_bioma_mes AS
SELECT b.bioma, t.ano, t.mes, SUM(f.qtd_focos)::int AS deteccoes
FROM dw.fato_focos f
JOIN dw.dim_tempo t ON f.sk_tempo = t.sk_tempo
JOIN dw.dim_bioma b ON f.sk_bioma = b.sk_bioma
GROUP BY b.bioma, t.ano, t.mes;

CREATE MATERIALIZED VIEW dw.mv_satelite_ano AS
SELECT s.satelite, s.sensor, f.ano, SUM(f.qtd_focos)::int AS deteccoes,
       SUM(CASE WHEN f.frp IS NULL THEN 1 ELSE 0 END)::int AS frp_ausente
FROM dw.fato_focos f
JOIN dw.dim_satelite s ON f.sk_satelite = s.sk_satelite
GROUP BY s.satelite, s.sensor, f.ano;

CREATE INDEX ON dw.mv_mensal_uf (ano, mes, uf_sigla);
CREATE INDEX ON dw.mv_anual_uf (ano, uf_sigla);
ANALYZE;
