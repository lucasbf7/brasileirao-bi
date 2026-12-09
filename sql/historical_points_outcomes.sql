
CREATE OR REPLACE VIEW
  `{project_id}.{dataset}.vw_historical_points_outcomes` AS

WITH base AS (
  SELECT
    season,
    team_name,
    position,
    points,
    ppj,

    -- Faixas de 5 pontos: 40-44, 45-49 etc.
    DIV(points, 5) * 5 AS faixa_inicio,

    -- Indicadores de classificação
    IF(position = 1, 1, 0) AS is_campeao,
    IF(position <= 4, 1, 0) AS is_g4,
    IF(position <= 6, 1, 0) AS is_g6,
    IF(position <= 12, 1, 0) AS is_g12,
    IF(position <= 16, 1, 0) AS is_permanencia,
    IF(position >= 17, 1, 0) AS is_rebaixamento

  FROM `{project_id}.{dataset}.vw_historical_standings`

  WHERE games = 38
    AND position BETWEEN 1 AND 20
),

aggregated AS (
  SELECT
    faixa_inicio,
    faixa_inicio + 4 AS faixa_fim,

    COUNT(*) AS total_clubes,
    COUNT(DISTINCT season) AS temporadas_representadas,

    MIN(points) AS pontos_minimos_observados,
    MAX(points) AS pontos_maximos_observados,

    ROUND(AVG(points), 2) AS media_pontos,
    ROUND(AVG(ppj), 3) AS media_ppj,
    ROUND(AVG(position), 2) AS posicao_media,

    SUM(is_campeao) AS qtd_campeoes,
    SUM(is_g4) AS qtd_g4,
    SUM(is_g6) AS qtd_g6,
    SUM(is_g12) AS qtd_g12,
    SUM(is_permanencia) AS qtd_permanencia,
    SUM(is_rebaixamento) AS qtd_rebaixados,

    ROUND(100 * AVG(is_campeao), 2) AS pct_campeao,
    ROUND(100 * AVG(is_g4), 2) AS pct_g4,
    ROUND(100 * AVG(is_g6), 2) AS pct_g6,
    ROUND(100 * AVG(is_g12), 2) AS pct_g12,
    ROUND(100 * AVG(is_permanencia), 2) AS pct_permanencia,
    ROUND(100 * AVG(is_rebaixamento), 2) AS pct_rebaixamento

  FROM base
  GROUP BY faixa_inicio
)

SELECT
  CONCAT(
    CAST(faixa_inicio AS STRING),
    '-',
    CAST(faixa_fim AS STRING)
  ) AS faixa_pontos,

  *
FROM aggregated;