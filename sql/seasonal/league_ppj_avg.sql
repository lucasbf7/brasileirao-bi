CREATE OR REPLACE VIEW `{project_id}.{dataset}.vw_league_ppj_avg_{season}` AS
SELECT
  {season} AS season,
  AVG(ppj_acumulado_overall) AS league_ppj_avg,
  AVG(ppj_last5_overall) AS league_ppj_last5_avg
FROM `{project_id}.{dataset}.agg_form_{season}`;
