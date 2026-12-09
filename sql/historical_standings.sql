
CREATE OR REPLACE VIEW
  `{project_id}.{dataset}.vw_historical_standings` AS

WITH csv_historico AS (
  SELECT
    season,
    CAST(NULL AS INT64) AS team_id,
    team_name,
    position,
    points,
    games,
    victories AS wins,
    draws,
    losses,
    goals_scored AS goals_for,
    goals_against,
    goals_difference AS goal_diff,
    ppj,
    points_on_field,
    points_adjustment,
    'CSV' AS source_type

  FROM `{project_id}.{dataset}.raw_historical_standings`

  WHERE season BETWEEN 2003 AND 2019
),

api_historico AS (
  SELECT
    season,
    team_id,
    ANY_VALUE(team_name) AS team_name,
    SUM(points) AS points,
    SUM(games_played) AS games,
    SUM(wins) AS wins,
    SUM(draws) AS draws,
    SUM(losses) AS losses,
    SUM(goals_for) AS goals_for,
    SUM(goals_against) AS goals_against,
    SUM(goal_diff) AS goal_diff

  FROM `{project_id}.{dataset}.agg_team_season_hist_23_25`

  WHERE season BETWEEN 2023 AND 2025

  GROUP BY season, team_id
),

api_2026 AS (
  SELECT
    season,
    team_id,
    team_name,
    points,
    games_played AS games,
    wins,
    draws,
    losses,
    goals_for,
    goals_against,
    goal_diff

  FROM `{project_id}.{dataset}.agg_team_season_hist_2026`

  WHERE season = 2026
),

api_unificada AS (
  SELECT * FROM api_historico
  UNION ALL
  SELECT * FROM api_2026
),

api_classificada AS (
  SELECT
    *,
    ROW_NUMBER() OVER (
      PARTITION BY season
      ORDER BY
        points DESC,
        wins DESC,
        goal_diff DESC,
        goals_for DESC,
        team_id
    ) AS position

  FROM api_unificada
),

api_final AS (
  SELECT
    season,
    team_id,
    team_name,
    position,
    points,
    games,
    wins,
    draws,
    losses,
    goals_for,
    goals_against,
    goal_diff,
    SAFE_DIVIDE(points, games) AS ppj,
    (3 * wins + draws) AS points_on_field,
    points - (3 * wins + draws) AS points_adjustment,
    'API' AS source_type

  FROM api_classificada
)

SELECT * FROM csv_historico
UNION ALL
SELECT * FROM api_final;
