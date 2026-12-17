from __future__ import annotations

from google.cloud import bigquery
from brasileirao_bi.bq.client import table_id
from brasileirao_bi.etl.transforms.mart import run_query
from brasileirao_bi.config.environment import require_hml, require_open_season_write
from brasileirao_bi.config.seasons import (
    CURRENT_SEASON,
    operational_table_name,
)



def create_cur_team_overrides(client: bigquery.Client) -> None:
    """
    Tabela pequena com correções manuais de nomes/siglas.
    """
    query = f"""
    CREATE OR REPLACE TABLE `{table_id("cur_team_overrides")}` AS
    SELECT * FROM UNNEST([
      STRUCT(1780 AS team_id, 'Vasco' AS team_short_name, 'VAS' AS team_abbr),
      STRUCT(1766 AS team_id, 'Atlético Mineiro' AS team_short_name, 'CAM' AS team_abbr),
      STRUCT(1768 AS team_id, 'Athletico Paranaense' AS team_short_name, 'CAP' AS team_abbr),
      STRUCT(4287 AS team_id, 'Remo' AS team_short_name, 'REM' AS team_abbr),

      STRUCT(6684 AS team_id, 'Internacional' AS team_short_name, 'INT' AS team_abbr),
      STRUCT(1776 AS team_id, 'São Paulo' AS team_short_name, 'SAO' AS team_abbr),
      STRUCT(1767 AS team_id, 'Grêmio' AS team_short_name, 'GRE' AS team_abbr),

      STRUCT(1838 AS team_id, 'América-MG' AS team_short_name, 'AME' AS team_abbr),
      STRUCT(3988 AS team_id, 'Atlético-GO' AS team_short_name, 'ACG' AS team_abbr),
      STRUCT(1778 AS team_id, 'Sport' AS team_short_name, 'SPO' AS team_abbr),
      STRUCT(1837 AS team_id, 'Ceará' AS team_short_name, 'CEA' AS team_abbr),
      STRUCT(3984 AS team_id, 'Fortaleza' AS team_short_name, 'FOR' AS team_abbr),
      STRUCT(4241 AS team_id, 'Coritiba' AS team_short_name, 'CFC' AS team_abbr)
    ])
    """
    run_query(client, query, "cur_team_overrides")


def create_cur_matches_current(client):
    query = f"""
    CREATE OR REPLACE TABLE `{table_id(operational_table_name("cur_matches"))}` AS
    SELECT
        match_id,
        season,
        matchday,
        match_date,
        utc_date,
        status,
        home_team_id,
        away_team_id,
        goals_home,
        goals_away
    FROM `{table_id("raw_matches")}`
    WHERE season = {CURRENT_SEASON}
    """
    run_query(client, query, operational_table_name("cur_matches"))


def create_cur_matches_hist(client):
    query = f"""
    CREATE OR REPLACE TABLE `{table_id("cur_matches_hist_23_25")}` AS
    SELECT
        match_id,
        season,
        matchday,
        match_date,
        utc_date,
        status,
        home_team_id,
        away_team_id,
        goals_home,
        goals_away
    FROM `{table_id("raw_matches")}`
    WHERE season IN (2023, 2024, 2025)
    """
    run_query(client, query, "cur_matches_hist_23_25")


def create_cur_team_results_current(client):
    query = f"""
    CREATE OR REPLACE TABLE `{table_id(operational_table_name("cur_team_match_results"))}` AS
    WITH base AS (
        SELECT *
        FROM `{table_id(operational_table_name("cur_matches"))}`
        -- sem filtro (ALL)
    )

    SELECT
        match_id,
        season,
        matchday,
        match_date,
        status,

        home_team_id AS team_id,
        away_team_id AS opponent_team_id,
        TRUE AS is_home,

        goals_home AS goals_for,
        goals_away AS goals_against,

        CASE WHEN status='FINISHED' THEN (goals_home - goals_away) ELSE NULL END AS goal_diff,

        CASE
            WHEN status!='FINISHED' THEN NULL
            WHEN goals_home > goals_away THEN 3
            WHEN goals_home = goals_away THEN 1
            ELSE 0
        END AS points,

        CASE
            WHEN status!='FINISHED' THEN NULL
            WHEN goals_home > goals_away THEN 'W'
            WHEN goals_home = goals_away THEN 'D'
            ELSE 'L'
        END AS result
    FROM base

    UNION ALL

    SELECT
        match_id,
        season,
        matchday,
        match_date,
        status,

        away_team_id AS team_id,
        home_team_id AS opponent_team_id,
        FALSE AS is_home,

        goals_away AS goals_for,
        goals_home AS goals_against,

        CASE WHEN status='FINISHED' THEN (goals_away - goals_home) ELSE NULL END AS goal_diff,

        CASE
            WHEN status!='FINISHED' THEN NULL
            WHEN goals_away > goals_home THEN 3
            WHEN goals_away = goals_home THEN 1
            ELSE 0
        END AS points,

        CASE
            WHEN status!='FINISHED' THEN NULL
            WHEN goals_away > goals_home THEN 'W'
            WHEN goals_away = goals_home THEN 'D'
            ELSE 'L'
        END AS result
    FROM base
    """
    run_query(client, query, operational_table_name("cur_team_match_results"))


def create_cur_team_results_hist(client):
    query = f"""
    CREATE OR REPLACE TABLE `{table_id("cur_team_match_results_hist_23_25")}` AS
    WITH base AS (
        SELECT *
        FROM `{table_id("cur_matches_hist_23_25")}`
        -- sem filtro de status aqui (ALL)
    )

    SELECT
        match_id,
        season,
        matchday,
        match_date,
        status,

        home_team_id AS team_id,
        away_team_id AS opponent_team_id,
        TRUE AS is_home,

        goals_home AS goals_for,
        goals_away AS goals_against,

        CASE WHEN status='FINISHED' THEN (goals_home - goals_away) ELSE NULL END AS goal_diff,

        CASE
            WHEN status!='FINISHED' THEN NULL
            WHEN goals_home > goals_away THEN 3
            WHEN goals_home = goals_away THEN 1
            ELSE 0
        END AS points,

        CASE
            WHEN status!='FINISHED' THEN NULL
            WHEN goals_home > goals_away THEN 'W'
            WHEN goals_home = goals_away THEN 'D'
            ELSE 'L'
        END AS result
    FROM base

    UNION ALL

    SELECT
        match_id,
        season,
        matchday,
        match_date,
        status,

        away_team_id AS team_id,
        home_team_id AS opponent_team_id,
        FALSE AS is_home,

        goals_away AS goals_for,
        goals_home AS goals_against,

        CASE WHEN status='FINISHED' THEN (goals_away - goals_home) ELSE NULL END AS goal_diff,

        CASE
            WHEN status!='FINISHED' THEN NULL
            WHEN goals_away > goals_home THEN 3
            WHEN goals_away = goals_home THEN 1
            ELSE 0
        END AS points,

        CASE
            WHEN status!='FINISHED' THEN NULL
            WHEN goals_away > goals_home THEN 'W'
            WHEN goals_away = goals_home THEN 'D'
            ELSE 'L'
        END AS result
    FROM base
    """
    run_query(client, query, "cur_team_match_results_hist_23_25")


def create_dim_teams_latest(client: bigquery.Client) -> None:
    query = f"""
    CREATE OR REPLACE TABLE `{table_id("dim_teams_latest")}` AS
    WITH latest AS (
      SELECT
        team_id,
        team_name,
        team_short_name,
        team_abbr,
        season AS season_source
      FROM `{table_id("raw_teams")}`
      QUALIFY ROW_NUMBER() OVER (PARTITION BY team_id ORDER BY season DESC) = 1
    )
    SELECT
      l.team_id,
      l.team_name,
      COALESCE(o.team_short_name, l.team_short_name) AS team_short_name,
      COALESCE(o.team_abbr, l.team_abbr) AS team_abbr,
      l.season_source
    FROM latest l
    LEFT JOIN `{table_id("cur_team_overrides")}` o
      ON o.team_id = l.team_id
    """
    run_query(client, query, "dim_teams_latest")


def create_agg_team_season_current(client: bigquery.Client) -> None:
    query = f"""
    CREATE OR REPLACE TABLE `{table_id(operational_table_name("agg_team_season"))}` AS
    WITH base AS (
        SELECT
            season,
            team_id,
            points,
            result,
            goals_for,
            goals_against,
            goal_diff
        FROM `{table_id(operational_table_name("cur_team_match_results"))}`
    )
    SELECT
        b.season,
        b.team_id,
        t.team_name,
        t.team_short_name,
        t.team_abbr,

        COUNT(1) AS games,
        COUNTIF(b.points IS NOT NULL) AS games_played,

        SUM(COALESCE(b.points, 0)) AS points,
        SUM(CASE WHEN b.points IS NOT NULL AND b.result = 'W' THEN 1 ELSE 0 END) AS wins,
        SUM(CASE WHEN b.points IS NOT NULL AND b.result = 'D' THEN 1 ELSE 0 END) AS draws,
        SUM(CASE WHEN b.points IS NOT NULL AND b.result = 'L' THEN 1 ELSE 0 END) AS losses,

        SUM(COALESCE(b.goals_for, 0)) AS goals_for,
        SUM(COALESCE(b.goals_against, 0)) AS goals_against,
        SUM(COALESCE(b.goal_diff, 0)) AS goal_diff,

        SAFE_DIVIDE(
            SUM(COALESCE(b.points, 0)),
            NULLIF(COUNTIF(b.points IS NOT NULL), 0)
        ) AS ppj
    FROM base b
    LEFT JOIN `{table_id("dim_teams_latest")}` t
        ON t.team_id = b.team_id
    GROUP BY 1,2,3,4,5;
    """
    run_query(client, query, operational_table_name("agg_team_season"))


def create_agg_team_season_hist_23_25(client: bigquery.Client) -> None:
    query = f"""
    CREATE OR REPLACE TABLE `{table_id("agg_team_season_hist_23_25")}` AS
    WITH base AS (
      SELECT
        season,
        team_id,
        is_home,
        points,
        result,
        goals_for,
        goals_against,
        goal_diff
      FROM `{table_id("cur_team_match_results_hist_23_25")}`
    )
    SELECT
      b.season,
      b.team_id,
      t.team_name,
      t.team_short_name,
      t.team_abbr,

      CASE WHEN b.is_home THEN 'Casa' ELSE 'Fora' END AS home_away,

      COUNT(1) AS games,
      COUNTIF(b.points IS NOT NULL) AS games_played,

      SUM(COALESCE(b.points, 0)) AS points,
      SUM(CASE WHEN b.points IS NOT NULL AND b.result = 'W' THEN 1 ELSE 0 END) AS wins,
      SUM(CASE WHEN b.points IS NOT NULL AND b.result = 'D' THEN 1 ELSE 0 END) AS draws,
      SUM(CASE WHEN b.points IS NOT NULL AND b.result = 'L' THEN 1 ELSE 0 END) AS losses,

      SUM(COALESCE(b.goals_for, 0)) AS goals_for,
      SUM(COALESCE(b.goals_against, 0)) AS goals_against,
      SUM(COALESCE(b.goal_diff, 0)) AS goal_diff,

      SAFE_DIVIDE(SUM(COALESCE(b.points, 0)), NULLIF(COUNTIF(b.points IS NOT NULL), 0)) AS ppj
    FROM base b
    LEFT JOIN `{table_id("dim_teams_latest")}` t
      ON t.team_id = b.team_id
    GROUP BY 1,2,3,4,5,6;
    """
    run_query(client, query, "agg_team_season_hist_23_25")


def validate_curated_inputs(client: bigquery.Client) -> dict:
    """Valida a carga operacional antes de QUALQUER escrita (sem efeitos colaterais)."""
    require_hml()

    if CURRENT_SEASON not in (2026, 2027):
        raise RuntimeError(
            f"Temporada {CURRENT_SEASON} não homologada para CURATED."
        )

    # Preserva o comportamento da versão de regressão 2026.
    if CURRENT_SEASON == 2026:
        print("[PRECHECK] CURATED 2026 em HML: modo de regressão.")
        return {"season": 2026, "mode": "regression"}

    # Para 2027, não criar tabelas vazias se a API ainda não publicou os jogos.
    raw_query = f"""
        SELECT
            COUNT(*) AS matches,
            COUNT(DISTINCT match_id) AS distinct_matches,
            COUNTIF(match_id IS NULL) AS missing_match_ids,
            COUNTIF(matchday IS NULL OR matchday NOT BETWEEN 1 AND 38) AS invalid_matchdays,
            COUNTIF(home_team_id IS NULL OR away_team_id IS NULL
                    OR home_team_id = away_team_id) AS invalid_teams,
            COUNTIF(status IS NULL) AS missing_status,
            COUNTIF(status = 'FINISHED' AND
                    (goals_home IS NULL OR goals_away IS NULL)) AS invalid_finished_scores
        FROM `{table_id("raw_matches")}`
        WHERE season = {CURRENT_SEASON}
    """
    first = next(iter(client.query(raw_query).result()))
    checks = {
        "matches": first.matches,
        "distinct_matches": first.distinct_matches,
        "missing_match_ids": first.missing_match_ids,
        "invalid_matchdays": first.invalid_matchdays,
        "invalid_teams": first.invalid_teams,
        "missing_status": first.missing_status,
        "invalid_finished_scores": first.invalid_finished_scores,
    }
    if checks != {
        "matches": 380,
        "distinct_matches": 380,
        "missing_match_ids": 0,
        "invalid_matchdays": 0,
        "invalid_teams": 0,
        "missing_status": 0,
        "invalid_finished_scores": 0,
    }:
        raise RuntimeError(
            f"[BLOQUEADO] CURATED {CURRENT_SEASON}: calendário não pronto "
            f"ou inconsistente em raw_matches. Indicadores: {checks}"
        )

    # Garante 20 participantes, 38 jogos por clube, mando 19/19,
    # nome cadastrado na API e um único club_id canônico por ID da fonte.
    identity_query = f"""
        WITH games AS (
            SELECT home_team_id, away_team_id
            FROM `{table_id("raw_matches")}`
            WHERE season = {CURRENT_SEASON}
        ),
        participants AS (
            SELECT home_team_id AS team_id, TRUE AS is_home FROM games
            UNION ALL
            SELECT away_team_id AS team_id, FALSE AS is_home FROM games
        ),
        totals AS (
            SELECT
                team_id,
                COUNT(*) AS games,
                COUNTIF(is_home) AS home_games,
                COUNTIF(NOT is_home) AS away_games
            FROM participants
            GROUP BY team_id
        ),
        api_names AS (
            SELECT DISTINCT team_id
            FROM `{table_id("raw_teams")}`
        )
        SELECT
            t.team_id,
            t.games,
            t.home_games,
            t.away_games,
            COUNT(m.club_id) AS mapping_rows,
            COUNT(DISTINCT m.club_id) AS distinct_club_ids,
            COUNT(DISTINCT n.team_id) AS api_names_found
        FROM totals t
        LEFT JOIN `{table_id("map_club_identity")}` m
          ON m.source_system = 'football_data'
         AND m.source_identifier = CAST(t.team_id AS STRING)
        LEFT JOIN api_names n ON n.team_id = t.team_id
        GROUP BY 1, 2, 3, 4
    """
    teams = list(client.query(identity_query).result())
    problems = [
        {
            "team_id": t.team_id,
            "games": t.games,
            "home": t.home_games,
            "away": t.away_games,
            "mapping_rows": t.mapping_rows,
            "distinct_club_ids": t.distinct_club_ids,
            "api_names_found": t.api_names_found,
        }
        for t in teams
        if (t.games, t.home_games, t.away_games,
            t.mapping_rows, t.distinct_club_ids, t.api_names_found)
        != (38, 19, 19, 1, 1, 1)
    ]
    if len(teams) != 20 or problems:
        raise RuntimeError(
            f"[BLOQUEADO] CURATED {CURRENT_SEASON}: "
            f"esperados 20 clubes válidos, encontrados {len(teams)}. "
            f"Inconsistências: {problems}"
        )
    print(f"[PRECHECK] CURATED {CURRENT_SEASON}: 380 partidas, "
          "20 clubes, mando 19/19 e identidades verificadas.")
    return {"season": CURRENT_SEASON, "mode": "ready", **checks}


def run_curated_layer(client):
    require_open_season_write(CURRENT_SEASON, "CURATED")
    # O precheck confirma HML e não permite uma temporada incompleta.
    # PRECISA acontecer antes de qualquer CREATE OR REPLACE.
    validate_curated_inputs(client)

    print(f"\n=== Criando camada CURATED | Temporada {CURRENT_SEASON} ===\n")

    create_cur_matches_current(client)
    create_cur_team_results_current(client)

    # As tabelas legadas de 2023-25 são preservadas no processamento 2027.
    if CURRENT_SEASON == 2026:
        create_cur_matches_hist(client)
        create_cur_team_results_hist(client)

    create_cur_team_overrides(client)
    create_dim_teams_latest(client)

    create_agg_team_season_current(client)

    if CURRENT_SEASON == 2026:
        create_agg_team_season_hist_23_25(client)

    print("\n✅ Camada curated criada com sucesso\n")
