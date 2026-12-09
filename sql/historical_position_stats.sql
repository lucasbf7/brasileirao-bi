
CREATE OR REPLACE VIEW
  `{project_id}.{dataset}.vw_historical_position_stats` AS

WITH base AS (
  SELECT
    season,
    position,
    points,
    games,
    ppj
  FROM `{project_id}.{dataset}.vw_historical_standings`
),

recortes AS (
  SELECT
    'Historico completo' AS recorte,
    *
  FROM base

  UNION ALL

  SELECT
    'Formato atual' AS recorte,
    *
  FROM base
  WHERE games = 38
)

SELECT
  recorte,
  position,

  COUNT(*) AS temporadas_analisadas,

  ROUND(AVG(points), 2) AS pontos_medios,
  ROUND(AVG(ppj), 3) AS ppj_medio,

  APPROX_QUANTILES(points, 100)[OFFSET(25)] AS pontos_p25,
  APPROX_QUANTILES(points, 100)[OFFSET(50)] AS pontos_medianos,
  APPROX_QUANTILES(points, 100)[OFFSET(75)] AS pontos_p75,

  MIN(points) AS pontos_minimos,
  MAX(points) AS pontos_maximos

FROM recortes
GROUP BY recorte, position;
