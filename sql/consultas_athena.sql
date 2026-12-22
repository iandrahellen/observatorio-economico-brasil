
-- =====================================================
-- 1. CONSULTA DOS INDICADORES ECONÔMICOS MAIS RECENTES
-- =====================================================

SELECT
    ano,
    mes,
    ipca,
    selic_media,
    dolar_medio
FROM gold_indicadores_mensais
ORDER BY ano DESC, mes DESC
LIMIT 15;


-- =====================================================
-- 2. VALIDAÇÃO DA QUALIDADE DOS DADOS NA CAMADA GOLD
-- =====================================================

SELECT
    COUNT(*) AS total_registros,

    COUNT(DISTINCT CONCAT(
        CAST(ano AS VARCHAR),
        '-',
        LPAD(CAST(mes AS VARCHAR), 2, '0')
    )) AS meses_unicos,

    SUM(
        CASE
            WHEN ipca IS NULL
              OR selic_media IS NULL
              OR dolar_medio IS NULL
            THEN 1
            ELSE 0
        END
    ) AS registros_incompletos

FROM gold_indicadores_mensais;
