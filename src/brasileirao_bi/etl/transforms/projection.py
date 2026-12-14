from __future__ import annotations
import re

from brasileirao_bi.bq.client import table_id
from brasileirao_bi.etl.transforms.mart import run_query
from brasileirao_bi.config.seasons import (
    CURRENT_SEASON,
    model_table_name,
)
from brasileirao_bi.config.environment import require_hml


def validate_qa_tables(*names: str) -> None:
    for name in names:
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
            raise ValueError(f"Nome de tabela inválido: {name}")

    qa_flags = [name.startswith("qa_") for name in names]

    if any(qa_flags) and not all(qa_flags):
        raise ValueError(
            "Execução QA exige que todas as origens " "e destinos sejam tabelas qa_."
        )


def create_fact_projection_matches(
    client,
    alpha_difficulty: float = 0.35,
    source_table: str | None = None,
    target_table: str | None = None,
) -> None:
    """
    Projeção por partida futura (uma linha por time por jogo futuro),
    partindo de dim_future_matches_enriched.

    Observação: aqui a granularidade já é "team-level" (team_id + opponent_team_id),
    então o output serve tanto pra tabela de próximos jogos quanto pra agregações.
    """
    require_hml()
    source_table = source_table or model_table_name("dim_future_matches_enriched")
    target_table = target_table or model_table_name("fact_projection_matches")
    validate_qa_tables(source_table, target_table)

    query = f"""
    CREATE OR REPLACE TABLE `{table_id(target_table)}` AS
    WITH base AS (
        SELECT
            d.*,
            (1 - d.score_dificuldade_matchup) AS score_facilidade_matchup
        FROM `{table_id(source_table)}` d
    )
    SELECT
        match_id,
        season,
        matchday,
        match_date,
        status,

        -- granularidade correta (por time)
        team_id,
        team_name,
        team_short_name,
        team_abbr,

        is_home,
        turno_returno,
        ord_turno_returno,

        opponent_team_id,
        opp_team_name,
        opp_team_short_name,
        opp_team_abbr,

        hist_jogos_adv_local,
        ppj_hist_adv_local,
        saldo_gols_hist_adv_local,
        ppj_hist_fallback_local,
        ppj_forma_atual,
        ppj_hist_base,
        ppj_final_previsao,
        origem_ppj,

        ppj_vs_opp_shrink,
        score_dificuldade_matchup,
        categoria_matchup,
        score_facilidade_matchup,

        -- expected_points base
        ppj_final_previsao AS expected_points,

        -- expected_points ajustado por dificuldade
        GREATEST(
            0.0,
            LEAST(
                3.0,
                ppj_final_previsao * (
                    1 + ((COALESCE(score_facilidade_matchup, 0.5) - 0.5) * {alpha_difficulty})
                )
            )
        ) AS expected_points_adj,

        -- bucket base
        CASE
            WHEN ppj_final_previsao >= 2.5 THEN 3
            WHEN ppj_final_previsao >= 1.0 THEN 1
            ELSE 0
        END AS expected_points_bucket,

        -- bucket ajustado
        CASE
            WHEN (
                GREATEST(
                    0.0,
                    LEAST(
                        3.0,
                        ppj_final_previsao * (
                            1 + ((COALESCE(score_facilidade_matchup, 0.5) - 0.5) * {alpha_difficulty})
                        )
                    )
                )
            ) >= 2.5 THEN 3
            WHEN (
                GREATEST(
                    0.0,
                    LEAST(
                        3.0,
                        ppj_final_previsao * (
                            1 + ((COALESCE(score_facilidade_matchup, 0.5) - 0.5) * {alpha_difficulty})
                        )
                    )
                )
            ) >= 1.0 THEN 1
            ELSE 0
        END AS expected_points_bucket_adj,

        CASE
            WHEN ppj_final_previsao >= 2.5 THEN 'Vitória'
            WHEN ppj_final_previsao >= 1.0 THEN 'Empate'
            ELSE 'Derrota'
        END AS expected_result_bucket
    FROM base;
    """
    run_query(client, query, target_table)


def create_fact_projection_micro(
    client,
    source_running: str | None = None,
    source_projection: str | None = None,
    target_table: str | None = None,
) -> None:
    """
    Projeção "micro" por (season, team_id):
      - estado atual (último jogo finalizado do time na temporada)
      - soma das expectativas dos jogos restantes
      - destino (classificação/objetivo) calculado em SQL
    """
    require_hml()
    source_running = source_running or model_table_name("fact_matches_running")
    source_projection = source_projection or model_table_name("fact_projection_matches")
    target_table = target_table or model_table_name("fact_projection_micro")
    validate_qa_tables(source_running, source_projection, target_table)

    query = f"""
    CREATE OR REPLACE TABLE `{table_id(target_table)}` AS
    WITH teams AS (
        SELECT
            season,
            team_id,
            ANY_VALUE(team_name) AS team_name,
            ANY_VALUE(team_short_name) AS team_short_name,
            ANY_VALUE(team_abbr) AS team_abbr,
            COUNT(DISTINCT match_id) AS scheduled_games
        FROM `{table_id(source_running)}`
        WHERE season = {CURRENT_SEASON}
        GROUP BY season, team_id
    ),

    last_state AS (
        SELECT *
        FROM `{table_id(source_running)}`
        WHERE is_played = 1
          AND season = {CURRENT_SEASON}
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY season, team_id
            ORDER BY matchday DESC, match_date DESC, match_id DESC
        ) = 1
    ),
    future AS (
        SELECT
            season,
            team_id,

            COUNT(1) AS games_remaining,

            SUM(expected_points) AS expected_points_remaining,
            SUM(expected_points_adj) AS expected_points_adj_remaining,

            SUM(expected_points_bucket) AS expected_points_bucket_remaining,
            SUM(expected_points_bucket_adj) AS expected_points_bucket_adj_remaining
        FROM `{table_id(source_projection)}`
        WHERE season = {CURRENT_SEASON}
        GROUP BY 1,2
    ),
    base AS (
        SELECT
            t.season,
            t.team_id,
            t.team_name,
            t.team_short_name,
            t.team_abbr,

            COALESCE(ls.matchday, 0) AS matchday_atual,
            COALESCE(ls.pontos_acumulados, 0) AS points_so_far,
            COALESCE(ls.jogos_disputados, 0) AS games_played,
            t.scheduled_games,

            COALESCE(f.games_remaining, 0) AS games_remaining,

            -- contínuo (base)
            COALESCE(f.expected_points_remaining, 0.0) AS expected_points_remaining,
            (COALESCE(ls.pontos_acumulados, 0) + COALESCE(f.expected_points_remaining, 0.0)) AS projected_points_total,
            SAFE_DIVIDE((COALESCE(ls.pontos_acumulados, 0) + COALESCE(f.expected_points_remaining, 0.0)), NULLIF(t.scheduled_games, 0)) AS projected_ppj_total,

            -- contínuo (ajustado)
            COALESCE(f.expected_points_adj_remaining, 0.0) AS expected_points_adj_remaining,
            (COALESCE(ls.pontos_acumulados, 0) + COALESCE(f.expected_points_adj_remaining, 0.0)) AS projected_points_total_adj,
            SAFE_DIVIDE((COALESCE(ls.pontos_acumulados, 0) + COALESCE(f.expected_points_adj_remaining, 0.0)), NULLIF(t.scheduled_games, 0)) AS projected_ppj_total_adj,

            -- discreto (base)
            COALESCE(f.expected_points_bucket_remaining, 0) AS expected_points_bucket_remaining,
            (COALESCE(ls.pontos_acumulados, 0) + COALESCE(f.expected_points_bucket_remaining, 0)) AS projected_points_total_bucket,
            SAFE_DIVIDE((COALESCE(ls.pontos_acumulados, 0) + COALESCE(f.expected_points_bucket_remaining, 0)), NULLIF(t.scheduled_games, 0)) AS projected_ppj_total_bucket,

            -- discreto (ajustado)
            COALESCE(f.expected_points_bucket_adj_remaining, 0) AS expected_points_bucket_adj_remaining,
            (COALESCE(ls.pontos_acumulados, 0) + COALESCE(f.expected_points_bucket_adj_remaining, 0)) AS projected_points_total_bucket_adj,
            SAFE_DIVIDE((COALESCE(ls.pontos_acumulados, 0) + COALESCE(f.expected_points_bucket_adj_remaining, 0)), NULLIF(t.scheduled_games, 0)) AS projected_ppj_total_bucket_adj,

            -- comparação base
            (
              (COALESCE(ls.pontos_acumulados, 0) + COALESCE(f.expected_points_remaining, 0.0))
              - (COALESCE(ls.pontos_acumulados, 0) + COALESCE(f.expected_points_bucket_remaining, 0))
            ) AS delta_points_continuous_vs_bucket,

            (
              SAFE_DIVIDE((COALESCE(ls.pontos_acumulados, 0) + COALESCE(f.expected_points_remaining, 0.0)), NULLIF(t.scheduled_games, 0))
              - SAFE_DIVIDE((COALESCE(ls.pontos_acumulados, 0) + COALESCE(f.expected_points_bucket_remaining, 0)), NULLIF(t.scheduled_games, 0))
            ) AS delta_ppj_continuous_vs_bucket,

            -- comparação ajustada
            (
              (COALESCE(ls.pontos_acumulados, 0) + COALESCE(f.expected_points_adj_remaining, 0.0))
              - (COALESCE(ls.pontos_acumulados, 0) + COALESCE(f.expected_points_bucket_adj_remaining, 0))
            ) AS delta_points_adj_vs_bucket_adj,

            (
              SAFE_DIVIDE((COALESCE(ls.pontos_acumulados, 0) + COALESCE(f.expected_points_adj_remaining, 0.0)), NULLIF(t.scheduled_games, 0))
              - SAFE_DIVIDE((COALESCE(ls.pontos_acumulados, 0) + COALESCE(f.expected_points_bucket_adj_remaining, 0)), NULLIF(t.scheduled_games, 0))
            ) AS delta_ppj_adj_vs_bucket_adj
        FROM teams t
        LEFT JOIN last_state ls
          ON ls.season = t.season
         AND ls.team_id = t.team_id
        LEFT JOIN future f
          ON f.season = t.season
         AND f.team_id = t.team_id
    )
    SELECT
        b.*,

        CASE
            WHEN b.projected_ppj_total >= 2.05 THEN 'Briga por Título'
            WHEN b.projected_ppj_total >= 1.68 THEN 'Libertadores (G-4)'
            WHEN b.projected_ppj_total >= 1.53 THEN 'Pré-Libertadores (G-6)'
            WHEN b.projected_ppj_total >= 1.31 THEN 'Sul-Americana (G-12)'
            WHEN b.projected_ppj_total >= 1.18 THEN 'Permanece'
            WHEN b.projected_ppj_total >= 1.13 THEN 'Praticamente Rebaixado'
            ELSE 'Rebaixado'
        END AS destino
    FROM base b;
    """
    run_query(client, query, target_table)
