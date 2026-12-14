from __future__ import annotations

from brasileirao_bi.bq.client import table_id
from brasileirao_bi.config.seasons import model_history_sql, model_table_name
from brasileirao_bi.etl.transforms.mart import run_query


def create_agg_hist_local(client) -> None:
    history = model_history_sql()
    running = model_table_name("fact_matches_running")
    target = model_table_name("agg_hist_local")

    query = f"""
    CREATE OR REPLACE TABLE `{table_id(target)}` AS

    SELECT
        team_id,
        is_home,
        COUNT(*) AS jogos,

        SAFE_DIVIDE(
            SUM(COALESCE(points, 0)),
            COUNT(*)
        ) AS ppj_hist_fallback_local

    FROM `{table_id(running)}`

    WHERE season IN ({history})
      AND is_played = 1

    GROUP BY team_id, is_home
    """

    run_query(client, query, target)


def create_agg_hist_adv_local(client) -> None:
    history = model_history_sql()
    running = model_table_name("fact_matches_running")
    target = model_table_name("agg_hist_adv_local")

    query = f"""
    CREATE OR REPLACE TABLE `{table_id(target)}` AS

    WITH base AS (
        SELECT
            f.team_id,
            f.opponent_team_id,
            f.opp_team_name,
            f.opp_team_abbr,
            f.is_home,
            f.result,
            f.points,
            f.goal_diff

        FROM `{table_id(running)}` f

        WHERE f.season IN ({history})
          AND f.is_played = 1
    )

    SELECT
        b.team_id,
        b.opponent_team_id,
        b.opp_team_name,
        b.opp_team_abbr,
        b.is_home,

        COUNT(*) AS jogos,

        COUNTIF(b.result = 'W') AS vitorias,
        COUNTIF(b.result = 'D') AS empates,
        COUNTIF(b.result = 'L') AS derrotas,

        SAFE_DIVIDE(
            SUM(COALESCE(b.points, 0)),
            COUNT(*)
        ) AS ppj_hist_adv_local,

        SAFE_DIVIDE(
            SUM(COALESCE(b.goal_diff, 0)),
            COUNT(*)
        ) AS saldo_gols_hist_adv_local

    FROM base b

    GROUP BY
        b.team_id,
        b.opponent_team_id,
        b.opp_team_name,
        b.opp_team_abbr,
        b.is_home
    """

    run_query(client, query, target)
