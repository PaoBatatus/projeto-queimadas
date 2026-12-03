"""As 10 consultas analíticas como pipelines de agregação do MongoDB.

Banco dw_queimadas. Coleções:
  focos             recorte da fato (AQUA_M-T, 2021-2025), dimensões embutidas
  agg_anual_uf_taxa agregada completa (2010-2025), população referenciada por UF e ano
  agg_mensal_uf, agg_bioma_mes, agg_satelite_ano  demais agregadas completas

Documento de `focos`:
  {data, hora, tempo: {ano, mes, periodo_seco}, local: {municipio, uf, uf_nome, regiao},
   satelite, sensor, orbita, bioma, medidas: {frp, risco_fogo, precipitacao, dias_sem_chuva}}

Cada consulta devolve as mesmas colunas da versão SQL (para a validação cruzada).
Formato: CONSULTAS["Q1"] = (coleção, pipeline)
"""

REFERENCIA = {"satelite": "AQUA_M-T"}

CONSULTAS = {
    # Q1: série mensal
    "Q1": ("focos", [
        {"$match": REFERENCIA},
        {"$group": {"_id": {"ano": "$tempo.ano", "mes": "$tempo.mes"}, "deteccoes": {"$sum": 1}}},
        {"$project": {"_id": 0, "ano": "$_id.ano", "mes": "$_id.mes", "deteccoes": 1}},
        {"$sort": {"ano": 1, "mes": 1}},
    ]),

    # Q2: 10 UFs com mais detecções
    "Q2": ("focos", [
        {"$match": REFERENCIA},
        {"$group": {"_id": {"uf": "$local.uf", "nome": "$local.uf_nome"}, "deteccoes": {"$sum": 1}}},
        {"$sort": {"deteccoes": -1}},
        {"$limit": 10},
        {"$project": {"_id": 0, "uf_sigla": "$_id.uf", "uf_nome": "$_id.nome", "deteccoes": 1}},
    ]),

    # Q3: 3 UFs com maior taxa por 100 mil habitantes em cada ano (agregada completa)
    "Q3": ("agg_anual_uf_taxa", [
        {"$setWindowFields": {"partitionBy": "$ano", "sortBy": {"focos_por_100_mil": -1},
                              "output": {"posicao": {"$rank": {}}}}},
        {"$match": {"posicao": {"$lte": 3}}},
        {"$project": {"_id": 0, "ano": 1, "posicao": 1, "uf_sigla": 1, "deteccoes": 1,
                      "populacao": 1, "focos_por_100_mil": 1}},
        {"$sort": {"ano": 1, "posicao": 1}},
    ]),

    # Q4: mês de pico de cada bioma
    "Q4": ("focos", [
        {"$match": REFERENCIA},
        {"$group": {"_id": {"bioma": "$bioma", "mes": "$tempo.mes"}, "deteccoes": {"$sum": 1}}},
        {"$setWindowFields": {
            "partitionBy": "$_id.bioma", "sortBy": {"deteccoes": -1},
            "output": {"posicao": {"$rank": {}},
                       "total_bioma": {"$sum": "$deteccoes",
                                       "window": {"documents": ["unbounded", "unbounded"]}}}}},
        {"$match": {"posicao": 1}},
        {"$project": {"_id": 0, "bioma": "$_id.bioma", "mes_pico": "$_id.mes", "deteccoes": 1,
                      "pct_do_bioma": {"$round": [{"$multiply": [100, {"$divide": ["$deteccoes", "$total_bioma"]}]}, 1]}}},
        {"$sort": {"deteccoes": -1}},
    ]),

    # Q5: detecções e disponibilidade de FRP por satélite
    "Q5": ("focos", [
        {"$group": {"_id": {"satelite": "$satelite", "sensor": "$sensor", "orbita": "$orbita"},
                    "deteccoes": {"$sum": 1},
                    "frp_ausente": {"$sum": {"$cond": [{"$eq": [{"$ifNull": ["$medidas.frp", None]}, None]}, 1, 0]}}}},
        {"$project": {"_id": 0, "satelite": "$_id.satelite", "sensor": "$_id.sensor", "orbita": "$_id.orbita",
                      "deteccoes": 1,
                      "frp_ausente_pct": {"$round": [{"$multiply": [100, {"$divide": ["$frp_ausente", "$deteccoes"]}]}, 2]}}},
        {"$sort": {"deteccoes": -1}},
    ]),

    # Q6: posição das 5 UFs com mais detecções, ano a ano
    "Q6": ("focos", [
        {"$match": REFERENCIA},
        {"$group": {"_id": {"ano": "$tempo.ano", "uf": "$local.uf"}, "deteccoes": {"$sum": 1}}},
        {"$setWindowFields": {"partitionBy": "$_id.ano", "sortBy": {"deteccoes": -1},
                              "output": {"posicao": {"$rank": {}}}}},
        {"$match": {"posicao": {"$lte": 5}}},
        {"$project": {"_id": 0, "ano": "$_id.ano", "posicao": 1, "uf_sigla": "$_id.uf", "deteccoes": 1}},
        {"$sort": {"ano": 1, "posicao": 1}},
    ]),

    # Q7: tendência anual por região
    "Q7": ("focos", [
        {"$match": REFERENCIA},
        {"$group": {"_id": {"ano": "$tempo.ano", "regiao": "$local.regiao"}, "deteccoes": {"$sum": 1}}},
        {"$project": {"_id": 0, "ano": "$_id.ano", "regiao": "$_id.regiao", "deteccoes": 1}},
        {"$sort": {"ano": 1, "regiao": 1}},
    ]),

    # Q8: 20 municípios com mais detecções em 2024
    "Q8": ("focos", [
        {"$match": {**REFERENCIA, "tempo.ano": 2024}},
        {"$group": {"_id": {"municipio": "$local.municipio", "uf": "$local.uf"}, "deteccoes": {"$sum": 1}}},
        {"$sort": {"deteccoes": -1}},
        {"$limit": 20},
        {"$project": {"_id": 0, "municipio": "$_id.municipio", "uf_sigla": "$_id.uf", "deteccoes": 1}},
    ]),

    # Q9: fração das detecções no período seco, por bioma e ano
    "Q9": ("focos", [
        {"$match": {**REFERENCIA, "bioma": {"$ne": "Não informado"}}},
        {"$group": {"_id": {"bioma": "$bioma", "ano": "$tempo.ano"}, "deteccoes": {"$sum": 1},
                    "seco": {"$sum": {"$cond": ["$tempo.periodo_seco", 1, 0]}}}},
        {"$project": {"_id": 0, "bioma": "$_id.bioma", "ano": "$_id.ano", "deteccoes": 1,
                      "pct_periodo_seco": {"$round": [{"$multiply": [100, {"$divide": ["$seco", "$deteccoes"]}]}, 1]}}},
        {"$sort": {"bioma": 1, "ano": 1}},
    ]),

    # Q10: UFs mais acima da própria média em 2024 (agregada completa)
    "Q10": ("agg_anual_uf_taxa", [
        {"$group": {"_id": "$uf_sigla",
                    "taxa_2024": {"$max": {"$cond": [{"$eq": ["$ano", 2024]}, "$focos_por_100_mil", None]}},
                    "media_2010_2023": {"$avg": {"$cond": [{"$and": [{"$gte": ["$ano", 2010]}, {"$lte": ["$ano", 2023]}]},
                                                           "$focos_por_100_mil", None]}}}},
        {"$match": {"media_2010_2023": {"$gt": 0}, "taxa_2024": {"$ne": None}}},
        {"$project": {"_id": 0, "uf_sigla": "$_id", "taxa_2024": 1,
                      "media_2010_2023": {"$round": ["$media_2010_2023", 2]},
                      "razao": {"$round": [{"$divide": ["$taxa_2024", "$media_2010_2023"]}, 2]}}},
        {"$sort": {"razao": -1}},
    ]),
}

# Índices da coleção focos (experimento E10: com e sem índice)
INDICES_FOCOS = [
    [("satelite", 1), ("tempo.ano", 1), ("tempo.mes", 1)],
    [("tempo.ano", 1), ("local.uf", 1)],
    [("bioma", 1), ("tempo.mes", 1)],
]
