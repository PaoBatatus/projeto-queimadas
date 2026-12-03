-- Índices criados depois da carga (experimento E10: consultas sem e com índice)
CREATE INDEX IF NOT EXISTS ix_fato_tempo    ON dw.fato_focos (sk_tempo);
CREATE INDEX IF NOT EXISTS ix_fato_local    ON dw.fato_focos (sk_local);
CREATE INDEX IF NOT EXISTS ix_fato_satelite ON dw.fato_focos (sk_satelite);
CREATE INDEX IF NOT EXISTS ix_fato_bioma    ON dw.fato_focos (sk_bioma);
CREATE INDEX IF NOT EXISTS ix_fato_ano      ON dw.fato_focos (ano);
CREATE INDEX IF NOT EXISTS ix_tempo_ano_mes ON dw.dim_tempo (ano, mes);
CREATE INDEX IF NOT EXISTS ix_local_uf      ON dw.dim_local (uf_sigla);
CREATE INDEX IF NOT EXISTS ix_anual_ano_uf  ON dw.agg_anual_uf_taxa (ano, uf_sigla);
CREATE INDEX IF NOT EXISTS ix_mensal_ano    ON dw.agg_mensal_uf (ano, mes, uf_sigla);
ANALYZE;
