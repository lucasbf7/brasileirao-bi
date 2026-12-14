from __future__ import annotations

from google.cloud import bigquery

from brasileirao_bi.bq.client import table_id
from brasileirao_bi.config.seasons import model_history_sql, model_table_name
from brasileirao_bi.etl.transforms.mart import run_query


def create_agg_opponent_score(
    client: bigquery.Client,
    k_prior: int = 3,
) -> None:
    """
    Calcula o desempenho histórico contra adversários,
    utilizando shrinkage com prior de PPJ por mando.
    """
    if k_prior < 0:
        raise ValueError("k_prior deve ser >= 0")

    history = model_history_sql()
    running = model_table_name("fact_matches_running")
    hist_local = model_table_name("agg_hist_local")
    target = model_table_name("agg_opponent_score")

    query = f"""
    CREATE OR REPLACE TABLE `{table_id(target)}` AS

    WITH base AS (
        SELECT
            team_id,
            opponent_team_id,
            opp_team_name,
            opp_team_abbr,
            is_home,

            COUNT(*) AS jogos,
            COUNTIF(result = 'W') AS vitorias,
            COUNTIF(result = 'D') AS empates,
            COUNTIF(result = 'L') AS derrotas,

            SUM(COALESCE(points, 0)) AS pontos,
            SUM(COALESCE(goal_diff, 0)) AS saldo_gols

        FROM `{table_id(running)}`

        WHERE season IN ({history})
          AND is_played = 1

        GROUP BY 1, 2, 3, 4, 5
    ),

    fallback AS (
        SELECT
            team_id,
            is_home,
            ppj_hist_fallback_local AS prior_ppj

        FROM `{table_id(hist_local)}`
    ),

    calc AS (
        SELECT
            b.*,
            f.prior_ppj,

            SAFE_DIVIDE(
                b.pontos,
                b.jogos
            ) AS ppj_raw,

            SAFE_DIVIDE(
                b.pontos + COALESCE(f.prior_ppj, 0.0) * {k_prior},
                b.jogos + {k_prior}
            ) AS ppj_shrink

        FROM base b

        LEFT JOIN fallback f
            ON f.team_id = b.team_id
           AND f.is_home = b.is_home
    )

    SELECT
        *,

        SAFE_DIVIDE(
            ppj_shrink, 3.0
        ) AS score_facilidade,

        1 - SAFE_DIVIDE(
            ppj_shrink, 3.0
        ) AS score_dificuldade,

        CASE
            WHEN ppj_shrink >= 2.0 THEN 'Freguês'
            WHEN ppj_shrink <= 1.0 THEN 'Carrasco'
            ELSE 'Neutro'
        END AS categoria

    FROM calc
    """

    run_query(client, query, target)
