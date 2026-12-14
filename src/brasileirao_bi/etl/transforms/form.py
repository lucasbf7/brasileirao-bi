from __future__ import annotations

from brasileirao_bi.bq.client import table_id
from brasileirao_bi.config.environment import require_hml
from brasileirao_bi.config.seasons import (
    CURRENT_SEASON,
    operational_table_name,
    model_table_name,
)
from brasileirao_bi.etl.transforms.mart import run_query


def create_agg_form_current(
    client,
    source_table: str | None = None,
    target_table: str | None = None,
    season: int | None = None,
) -> None:
    """
    Calcula a forma recente da temporada selecionada.

    Permite utilizar fontes e destinos alternativos
    para backtesting sem alterar tabelas operacionais.
    """
    require_hml()

    source_table = source_table or model_table_name("fact_matches_running")
    target = target_table or model_table_name("agg_form")
    target_season = CURRENT_SEASON if season is None else season

    # Um cenário QA nunca pode sobrescrever a tabela operacional.
    if source_table.startswith("qa_") and not target.startswith("qa_"):
        raise ValueError("Uma origem QA exige destino com prefixo qa_.")

    if target.startswith("qa_") and not source_table.startswith("qa_"):
        raise ValueError("Um destino QA exige origem com prefixo qa_.")

    query = f"""
    CREATE OR REPLACE TABLE `{table_id(target)}` AS

    WITH played AS (
        SELECT *
        FROM `{table_id(source_table)}`
        WHERE season = {target_season}
          AND is_played = 1
    ),

    last_by_team_local AS (
        SELECT
            team_id,
            is_home,
            ppj_ultimos_5 AS ppj_last5_local
        FROM played
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY team_id, is_home
            ORDER BY matchday DESC, match_date DESC, match_id DESC
        ) = 1
    ),

    last_by_team_overall AS (
        SELECT
            team_id,
            ppj_ultimos_5 AS ppj_last5_overall,
            ppj_acumulado AS ppj_acumulado_overall,
            pontos_acumulados,
            jogos_disputados
        FROM played
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY team_id
            ORDER BY matchday DESC, match_date DESC, match_id DESC
        ) = 1
    )

    SELECT
        lbl.team_id,
        lbl.is_home,
        lbl.ppj_last5_local,
        lo.ppj_last5_overall,
        lo.ppj_acumulado_overall,
        lo.pontos_acumulados,
        lo.jogos_disputados

    FROM last_by_team_local lbl
    LEFT JOIN last_by_team_overall lo
        ON lo.team_id = lbl.team_id
    """

    run_query(client, query, target)
