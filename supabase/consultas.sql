-- 10 consultas analíticas no Supabase (PostgreSQL), schema dw
-- Mesmas perguntas de warehouse/consultas_sparksql.sql. Diferenças de dialeto:
--   * ROUND(x, n) no PostgreSQL só aceita numeric: médias de colunas real são convertidas com ::numeric.
-- Atenção: no Supabase a fato tem só o recorte (AQUA_M-T, 2021-2025); Q3 e Q10 usam a
-- tabela agregada completa (2010-2025).

-- Q1: Como variam mensalmente as detecções do satélite de referência?
SELECT t.ano, t.mes, SUM(f.qtd_focos) AS deteccoes
FROM dw.fato_focos f
JOIN dw.dim_tempo t    ON f.sk_tempo = t.sk_tempo
JOIN dw.dim_satelite s ON f.sk_satelite = s.sk_satelite
WHERE s.satelite_referencia
GROUP BY t.ano, t.mes
ORDER BY t.ano, t.mes;

-- Q2: Quais 10 UFs tiveram mais detecções do satélite de referência no período?
SELECT l.uf_sigla, l.uf_nome, SUM(f.qtd_focos) AS deteccoes
FROM dw.fato_focos f
JOIN dw.dim_local l    ON f.sk_local = l.sk_local
JOIN dw.dim_satelite s ON f.sk_satelite = s.sk_satelite
WHERE s.satelite_referencia
GROUP BY l.uf_sigla, l.uf_nome
ORDER BY deteccoes DESC
LIMIT 10;

-- Q3: Quais 3 UFs têm mais detecções por 100 mil habitantes em cada ano?
SELECT ano, posicao, uf_sigla, deteccoes, populacao, focos_por_100_mil
FROM (
    SELECT a.*, RANK() OVER (PARTITION BY ano ORDER BY focos_por_100_mil DESC) AS posicao
    FROM dw.agg_anual_uf_taxa a
) r
WHERE posicao <= 3
ORDER BY ano, posicao;

-- Q4: Em que mês cada bioma atinge o pico de detecções (acumulado 2010-2025)?
SELECT bioma, mes AS mes_pico, deteccoes, ROUND(100.0 * deteccoes / total_bioma, 1) AS pct_do_bioma
FROM (
    SELECT b.bioma, t.mes, SUM(f.qtd_focos) AS deteccoes,
           SUM(SUM(f.qtd_focos)) OVER (PARTITION BY b.bioma) AS total_bioma,
           RANK() OVER (PARTITION BY b.bioma ORDER BY SUM(f.qtd_focos) DESC) AS posicao
    FROM dw.fato_focos f
    JOIN dw.dim_tempo t    ON f.sk_tempo = t.sk_tempo
    JOIN dw.dim_bioma b    ON f.sk_bioma = b.sk_bioma
    JOIN dw.dim_satelite s ON f.sk_satelite = s.sk_satelite
    WHERE s.satelite_referencia
    GROUP BY b.bioma, t.mes
) x
WHERE posicao = 1
ORDER BY deteccoes DESC;

-- Q5: Como as detecções e a disponibilidade de FRP variam entre satélites?
SELECT s.satelite, s.sensor, s.orbita, SUM(f.qtd_focos) AS deteccoes,
       ROUND(100.0 * SUM(CASE WHEN f.frp IS NULL THEN 1 ELSE 0 END) / SUM(f.qtd_focos), 2) AS frp_ausente_pct
FROM dw.fato_focos f
JOIN dw.dim_satelite s ON f.sk_satelite = s.sk_satelite
GROUP BY s.satelite, s.sensor, s.orbita
ORDER BY deteccoes DESC;

-- Q6: Como mudou a posição das 5 UFs com mais detecções, ano a ano?
SELECT ano, posicao, uf_sigla, deteccoes
FROM (
    SELECT t.ano, l.uf_sigla, SUM(f.qtd_focos) AS deteccoes,
           RANK() OVER (PARTITION BY t.ano ORDER BY SUM(f.qtd_focos) DESC) AS posicao
    FROM dw.fato_focos f
    JOIN dw.dim_tempo t    ON f.sk_tempo = t.sk_tempo
    JOIN dw.dim_local l    ON f.sk_local = l.sk_local
    JOIN dw.dim_satelite s ON f.sk_satelite = s.sk_satelite
    WHERE s.satelite_referencia
    GROUP BY t.ano, l.uf_sigla
) r
WHERE posicao <= 5
ORDER BY ano, posicao;

-- Q7: Qual a tendência anual das detecções por região?
SELECT t.ano, l.regiao, SUM(f.qtd_focos) AS deteccoes
FROM dw.fato_focos f
JOIN dw.dim_tempo t    ON f.sk_tempo = t.sk_tempo
JOIN dw.dim_local l    ON f.sk_local = l.sk_local
JOIN dw.dim_satelite s ON f.sk_satelite = s.sk_satelite
WHERE s.satelite_referencia
GROUP BY t.ano, l.regiao
ORDER BY t.ano, l.regiao;

-- Q8: Quais 20 municípios tiveram mais detecções em 2024?
SELECT l.municipio, l.uf_sigla, SUM(f.qtd_focos) AS deteccoes
FROM dw.fato_focos f
JOIN dw.dim_tempo t    ON f.sk_tempo = t.sk_tempo
JOIN dw.dim_local l    ON f.sk_local = l.sk_local
JOIN dw.dim_satelite s ON f.sk_satelite = s.sk_satelite
WHERE s.satelite_referencia AND t.ano = 2024
GROUP BY l.municipio, l.uf_sigla
ORDER BY deteccoes DESC
LIMIT 20;

-- Q9: Que fração das detecções de cada bioma ocorre no período seco (jul-out), ano a ano?
SELECT b.bioma, t.ano,
       SUM(f.qtd_focos) AS deteccoes,
       ROUND(100.0 * SUM(CASE WHEN t.periodo_seco THEN f.qtd_focos ELSE 0 END) / SUM(f.qtd_focos), 1) AS pct_periodo_seco
FROM dw.fato_focos f
JOIN dw.dim_tempo t    ON f.sk_tempo = t.sk_tempo
JOIN dw.dim_bioma b    ON f.sk_bioma = b.sk_bioma
JOIN dw.dim_satelite s ON f.sk_satelite = s.sk_satelite
WHERE s.satelite_referencia AND b.bioma <> 'Não informado'
GROUP BY b.bioma, t.ano
ORDER BY b.bioma, t.ano;

-- Q10: Quais UFs ficaram mais acima da própria média em 2024 (taxa por 100 mil vs média 2010-2023)?
SELECT a.uf_sigla, a.focos_por_100_mil AS taxa_2024,
       ROUND(m.media_2010_2023::numeric, 2) AS media_2010_2023,
       ROUND((a.focos_por_100_mil / m.media_2010_2023)::numeric, 2) AS razao
FROM dw.agg_anual_uf_taxa a
JOIN (SELECT uf_sigla, AVG(focos_por_100_mil) AS media_2010_2023
      FROM dw.agg_anual_uf_taxa
      WHERE ano BETWEEN 2010 AND 2023
      GROUP BY uf_sigla) m ON a.uf_sigla = m.uf_sigla
WHERE a.ano = 2024 AND m.media_2010_2023 > 0
ORDER BY razao DESC;
