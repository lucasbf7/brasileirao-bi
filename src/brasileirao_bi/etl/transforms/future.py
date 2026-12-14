from __future__ import annotations
import re

from brasileirao_bi.bq.client import table_id
from brasileirao_bi.etl.transforms.mart import run_query
from brasileirao_bi.config.seasons import (
    CURRENT_SEASON,
    operational_table_name,
    model_table_name,
)
from brasileirao_bi.config.environment import require_hml


def create_dim_future_matches_enriched(
    client,
    min_hist_games: int = 3,
    w_hist_fallback: float = 0.2,
    w_form_fallback: float = 0.8,
    source_matches: str | None = None,
    source_form: str | None = None,
    target_table: str | None = None,
) -> None:

    require_hml()

    source_matches = source_matches or model_table_name("fact_matches_running")
    target_table = target_table or model_table_name("dim_future_matches_enriched")
    hist_adv = model_table_name("agg_hist_adv_local")
    hist_local = model_table_name("agg_hist_local")
    opponent_score = model_table_name("agg_opponent_score")

    source_form = (
        source_form if source_form is not None else operational_table_name("agg_form")
    )

    tables = (source_matches, source_form, target_table)

    if any(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name) is None for name in tables):
        raise ValueError("Nome de tabela inválido.")

    if any(name.startswith("qa_") for name in tables):
        if not all(name.startswith("qa_") for name in tables):
            raise ValueError(
                "Backtesting exige que partidas, forma "
                "e destino utilizem tabelas qa_."
            )
    query = f"""
    CREATE OR REPLACE TABLE `{table_id(target_table)}` AS
    WITH
    future AS (
        SELECT *
        FROM `{table_id(source_matches)}`
        WHERE is_played = 0
          AND season = {CURRENT_SEASON}
    ),

    adv_local AS (
        SELECT
            team_id, opponent_team_id, is_home,
            jogos,
            ppj_hist_adv_local,
            saldo_gols_hist_adv_local
        FROM `{table_id(hist_adv)}`
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY team_id, opponent_team_id, is_home
            ORDER BY jogos DESC
        ) = 1
    ),

    fallback_local AS (
        SELECT
            team_id, is_home,
            ppj_hist_fallback_local
        FROM `{table_id(hist_local)}`
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY team_id, is_home
            ORDER BY ppj_hist_fallback_local DESC
        ) = 1
    ),

    form_current AS (
        SELECT
            team_id,
            is_home,
            ppj_last5_local,
            ppj_last5_overall,
            ppj_acumulado_overall,
            pontos_acumulados,
            jogos_disputados
        FROM `{table_id(source_form)}`
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY team_id, is_home
            ORDER BY jogos_disputados DESC, pontos_acumulados DESC
        ) = 1
    ),

    opp_score AS (
        SELECT
            team_id, opponent_team_id, is_home,
            ppj_shrink,
            score_dificuldade,
            categoria
        FROM `{table_id(opponent_score)}`
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY team_id, opponent_team_id, is_home
            ORDER BY score_dificuldade DESC
        ) = 1
    ),

    base AS (
        SELECT
            f.match_id,
            f.season,
            f.matchday,
            f.match_date,
            f.utc_date,
            f.status,

            f.team_id,
            f.opponent_team_id,
            f.is_home,

            f.turno_returno,
            f.ord_turno_returno,

            f.team_name,
            f.team_short_name,
            f.team_abbr,

            f.opp_team_name,
            f.opp_team_short_name,
            f.opp_team_abbr,

            al.jogos AS hist_jogos_adv_local,
            al.ppj_hist_adv_local,
            al.saldo_gols_hist_adv_local,

            fl.ppj_hist_fallback_local,

            COALESCE(
                fc.ppj_last5_local,
                fc.ppj_last5_overall,
                fc.ppj_acumulado_overall
            ) AS ppj_forma_atual,
            
            fc.jogos_disputados AS jogos_disputados_atual,
            fc.pontos_acumulados AS pontos_acumulados_atual,

            os.ppj_shrink AS ppj_vs_opp_shrink,
            os.score_dificuldade AS score_dificuldade_matchup,
            COALESCE(os.categoria, 'N/A') AS categoria_matchup
        FROM future f
        LEFT JOIN adv_local al
            ON al.team_id = f.team_id
            AND al.opponent_team_id = f.opponent_team_id
            AND al.is_home = f.is_home
        LEFT JOIN fallback_local fl
            ON fl.team_id = f.team_id
            AND fl.is_home = f.is_home
        LEFT JOIN form_current fc
            ON fc.team_id = f.team_id
            AND fc.is_home = f.is_home
        LEFT JOIN opp_score os
            ON os.team_id = f.team_id
            AND os.opponent_team_id = f.opponent_team_id
            AND os.is_home = f.is_home
    ),

    scored AS (
        SELECT
            b.*,

            COALESCE(b.ppj_hist_adv_local, b.ppj_hist_fallback_local) AS ppj_hist_base,

            -- pesos dinâmicos (mantém comportamento)
            CASE
                WHEN COALESCE(b.jogos_disputados_atual, 0) >= 10 THEN 0.60
                WHEN COALESCE(b.jogos_disputados_atual, 0) >= 5  THEN 0.75
                ELSE 0.90
            END AS w_form_dyn,

            CASE
                WHEN COALESCE(b.jogos_disputados_atual, 0) >= 10 THEN 0.40
                WHEN COALESCE(b.jogos_disputados_atual, 0) >= 5  THEN 0.25
                ELSE 0.10
            END AS w_hist_dyn,

            -- peso do histórico adv_local baseado na amostra (0..1)
            LEAST(
                1.0,
                SAFE_DIVIDE(COALESCE(b.hist_jogos_adv_local, 0), CAST({min_hist_games} AS FLOAT64))
            ) AS w_adv_sample,

            -- histórico efetivo: se tenho adv_local, ele “puxa” o fallback conforme a amostra cresce
            (
                LEAST(
                1.0,
                SAFE_DIVIDE(COALESCE(b.hist_jogos_adv_local, 0), CAST({min_hist_games} AS FLOAT64))
                ) * COALESCE(b.ppj_hist_adv_local, b.ppj_hist_fallback_local)
                +
                (1.0 - LEAST(
                1.0,
                SAFE_DIVIDE(COALESCE(b.hist_jogos_adv_local, 0), CAST({min_hist_games} AS FLOAT64))
                )) * COALESCE(b.ppj_hist_fallback_local, b.ppj_hist_adv_local)
            ) AS ppj_hist_effective,

            -- PPJ final com 4 cenários
            CASE
                -- A) tem adv_local (mesmo que fraco): usa hist_effective + forma
                WHEN b.ppj_hist_adv_local IS NOT NULL THEN
                ( (CASE
                        WHEN COALESCE(b.jogos_disputados_atual, 0) >= 10 THEN 0.40
                        WHEN COALESCE(b.jogos_disputados_atual, 0) >= 5  THEN 0.25
                        ELSE 0.10
                    END) * (
                    (
                        LEAST(
                        1.0,
                        SAFE_DIVIDE(COALESCE(b.hist_jogos_adv_local, 0), CAST({min_hist_games} AS FLOAT64))
                        ) * COALESCE(b.ppj_hist_adv_local, b.ppj_hist_fallback_local)
                        +
                        (1.0 - LEAST(
                        1.0,
                        SAFE_DIVIDE(COALESCE(b.hist_jogos_adv_local, 0), CAST({min_hist_games} AS FLOAT64))
                        )) * COALESCE(b.ppj_hist_fallback_local, b.ppj_hist_adv_local)
                    )
                    )
                )
                +
                ( (CASE
                        WHEN COALESCE(b.jogos_disputados_atual, 0) >= 10 THEN 0.60
                        WHEN COALESCE(b.jogos_disputados_atual, 0) >= 5  THEN 0.75
                        ELSE 0.90
                    END) * COALESCE(b.ppj_forma_atual, b.ppj_hist_adv_local, b.ppj_hist_fallback_local)
                )

                -- B) sem adv_local, mas tem fallback: fallback fraco + forma forte
                WHEN b.ppj_hist_fallback_local IS NOT NULL THEN
                ({w_hist_fallback} * b.ppj_hist_fallback_local)
                +
                ({w_form_fallback} * COALESCE(b.ppj_forma_atual, b.ppj_hist_fallback_local))

                -- C) só forma
                WHEN b.ppj_forma_atual IS NOT NULL THEN
                b.ppj_forma_atual

                -- D) nada
                ELSE 1.5
            END AS ppj_final_previsao,

            CASE
                WHEN b.ppj_hist_adv_local IS NOT NULL THEN 'HIST_ADV_LOCAL_(SHRUNK)+FORM_DYN'
                WHEN b.ppj_hist_fallback_local IS NOT NULL THEN 'HIST_FALLBACK_WEAK+FORM'
                WHEN b.ppj_forma_atual IS NOT NULL THEN 'FORM_ONLY_NO_HIST'
                ELSE 'BASELINE_NO_DATA'
            END AS origem_ppj

            FROM base b
    )

    SELECT
        s.*,
        CASE
            WHEN s.ppj_final_previsao >=
                CASE
                    WHEN categoria_matchup = 'Freguês' THEN 1.8
                    WHEN categoria_matchup = 'Neutro' THEN 2.0
                    WHEN categoria_matchup = 'Carrasco' THEN 2.2
                    ELSE 2.0
                END            
            THEN 'Vitória'

            WHEN s.ppj_final_previsao >= 1.2 THEN 'Empate'
            ELSE 'Derrota'
        END AS resultado_esperado_matchup
    FROM scored s;
    """
    run_query(client, query, target_table)
    # INTEGRACAO_PRIOR_PROMOVIDOS_V1
    from brasileirao_bi.etl.transforms.promoted_prior_integration import apply_dynamic_promoted_prior
    apply_dynamic_promoted_prior(
        client,
        source_running=source_matches,
        target_table=target_table,
        season=CURRENT_SEASON,
    )
