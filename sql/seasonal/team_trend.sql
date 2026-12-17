CREATE OR REPLACE VIEW `{project_id}.{dataset}.vw_team_trend_{season}` AS
WITH f AS (
  SELECT
    {season} AS season,
    team_id,

    MAX(ppj_acumulado_overall) AS ppj_geral,
    MAX(ppj_last5_overall) AS ppj_last5,

    (MAX(ppj_last5_overall) - MAX(ppj_acumulado_overall)) AS delta_ppj_forma
  FROM `{project_id}.{dataset}.agg_form_{season}`
  GROUP BY team_id
)

SELECT
  season,
  team_id,
  ppj_geral,
  ppj_last5,
  delta_ppj_forma,

  CASE
    WHEN delta_ppj_forma >= 0.25 THEN 'Forte subida'
    WHEN delta_ppj_forma >= 0.10 THEN 'Subindo'
    WHEN delta_ppj_forma > -0.10 THEN 'Estável'
    WHEN delta_ppj_forma > -0.25 THEN 'Caindo'
    ELSE 'Forte queda'
  END AS tendencia_label
FROM f;
