
CREATE OR REPLACE VIEW
  `{project_id}.{dataset}.vw_historical_thresholds` AS

SELECT
  season,

  MAX(IF(position = 1, points, NULL)) AS pontos_campeao,
  MAX(IF(position = 4, points, NULL)) AS pontos_g4,
  MAX(IF(position = 6, points, NULL)) AS pontos_g6,
  MAX(IF(position = 12, points, NULL)) AS pontos_12,
  MAX(IF(position = 16, points, NULL)) AS pontos_16,
  MAX(IF(position = 17, points, NULL)) AS pontos_17,

  MAX(IF(position = 1, ppj, NULL)) AS ppj_campeao,
  MAX(IF(position = 4, ppj, NULL)) AS ppj_g4,
  MAX(IF(position = 6, ppj, NULL)) AS ppj_g6,
  MAX(IF(position = 12, ppj, NULL)) AS ppj_12,
  MAX(IF(position = 16, ppj, NULL)) AS ppj_16,
  MAX(IF(position = 17, ppj, NULL)) AS ppj_17,

  MAX(games) AS jogos_por_clube,
  COUNT(*) AS quantidade_clubes

FROM `{project_id}.{dataset}.vw_historical_standings`

GROUP BY season;
