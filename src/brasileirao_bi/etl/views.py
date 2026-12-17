from __future__ import annotations

import os
from pathlib import Path
from google.cloud import bigquery

from brasileirao_bi.etl.transforms.mart import run_query
from brasileirao_bi.bq.client import table_id
from brasileirao_bi.config.environment import require_hml, require_open_season_write
from brasileirao_bi.config.seasons import CURRENT_SEASON, model_table_name

SQL_DIR = Path(__file__).resolve().parents[3] / "sql"


def read_sql(filename: str) -> str:
    return (SQL_DIR / filename).read_text(encoding="utf-8")


def create_view_from_file(client: bigquery.Client, filename: str, view_name: str) -> None:
    project_id = os.environ["GCP_PROJECT_ID"]
    dataset = os.environ["BQ_DATASET"]

    query = read_sql(filename).format(
        project_id=project_id,
        dataset=dataset,
    )
    run_query(client, query, view_name)


def run_views_layer(client: bigquery.Client) -> None:
    require_open_season_write(CURRENT_SEASON, "VIEWS LEGADAS")
    print("\n=== Criando views analíticas ===\n")

    create_view_from_file(client, "dim_teams.sql", "vw_dim_teams")
    create_view_from_file(client, "future_matches_next5_2026.sql", "vw_future_matches_next5_2026")
    create_view_from_file(client, "historical_standings.sql", "vw_historical_standings")
    create_view_from_file(client, "historical_position_stats.sql", "vw_historical_position_stats")
    create_view_from_file(client, "historical_points_outcomes.sql", "vw_historical_points_outcomes")
    create_view_from_file(client, "historical_thresholds.sql", "vw_historical_thresholds")
    create_view_from_file(client, "league_ppj_avg_2026.sql", "vw_league_ppj_avg_2026")
    create_view_from_file(client, "league_projection.sql", "vw_league_projection")
    create_view_from_file(client, "monte_carlo_matches_2026.sql", "vw_monte_carlo_matches_2026")
    create_view_from_file(client, "monte_carlo_summary_2026.sql", "vw_monte_carlo_summary_2026")
    create_view_from_file(client, "monte_carlo_neighbors_2026.sql", "vw_monte_carlo_neighbors_2026")
    create_view_from_file(client, "over_under_achievers_2026.sql", "vw_over_under_achievers_2026")
    create_view_from_file(client, "points_real_vs_projected_2026.sql", "vw_points_real_vs_projected_2026")
    create_view_from_file(client, "projection_by_match_2026.sql", "vw_projection_by_match_2026")
    create_view_from_file(client, "team_form.sql", "vw_team_form")
    create_view_from_file(client, "team_trend_2026.sql", "vw_team_trend_2026")
    create_view_from_file(client, "team_trend_matchday.sql", "vw_team_trend_matchday")
    create_view_from_file(client, "team_trend_matchday_2026.sql", "vw_team_trend_matchday_2026")

    print("\n✅ Views analíticas criadas com sucesso\n")

# Views da temporada operacional: coexistem com as views legadas de 2026.
# As views historicas (2003-2019, 2023-2026) nao sao reescritas aqui.
SEASONAL_SQL_DIR = SQL_DIR / "seasonal"
SEASONAL_PRE = (
    ("dim_teams.sql", "vw_dim_teams"),
    ("projection_by_match.sql", "vw_projection_by_match"),
    ("future_matches_next5.sql", "vw_future_matches_next5"),
    ("league_ppj_avg.sql", "vw_league_ppj_avg"),
    ("league_projection.sql", "vw_league_projection"),
    ("team_form.sql", "vw_team_form"),
    ("team_trend.sql", "vw_team_trend"),
    ("team_trend_matchday_base.sql", "vw_team_trend_matchday_base"),
    ("team_trend_matchday.sql", "vw_team_trend_matchday"),
    ("points_real_vs_projected.sql", "vw_points_real_vs_projected"),
    ("over_under_achievers.sql", "vw_over_under_achievers"),
    ("monte_carlo_matches.sql", "vw_monte_carlo_matches"),
)
SEASONAL_POST = (
    ("monte_carlo_summary.sql", "vw_monte_carlo_summary"),
    ("monte_carlo_neighbors.sql", "vw_monte_carlo_neighbors"),
)


def render_seasonal_views(season: int, phase: str) -> list[tuple[str, str]]:
    """Retorna (nome_da_view, SQL) sem acessar o BigQuery nem escrever dados."""
    year = int(season)
    if not 2026 <= year <= 2100:
        raise ValueError(f"Temporada invalida: {year}")
    if phase not in ("pre", "post"):
        raise ValueError("phase deve ser 'pre' ou 'post'")
    files = SEASONAL_PRE if phase == "pre" else SEASONAL_POST
    project = os.environ["GCP_PROJECT_ID"]
    dataset = os.environ["BQ_DATASET"]
    results: list[tuple[str, str]] = []
    for filename, basename in files:
        name = f"{basename}_{year}"
        template = (SEASONAL_SQL_DIR / filename).read_text(encoding="utf-8")
        sql = template.format(
            project_id=project, dataset=dataset, season=year,
            matches_enriched=model_table_name("matches_enriched", year),
            fact_matches_running=model_table_name("fact_matches_running", year),
            fact_projection_matches=model_table_name("fact_projection_matches", year),
            fact_projection_micro=model_table_name("fact_projection_micro", year),
        )
        expected_ddl = f"`{table_id(name)}`"
        if expected_ddl not in sql.split(" AS", 1)[0]:
            raise ValueError(f"CREATE VIEW nao corresponde ao destino: {name}")
        results.append((name, sql))
    return results


def run_seasonal_views_layer(
    client: bigquery.Client,
    season: int | None = None,
    phase: str = "pre",
    *,
    execute: bool = False,
) -> list[str]:
    """Views por temporada. execute=False realiza dry-run local, sem consultas BQ.

    Sequencia: pre -> run_monte_carlo -> post. A habilitacao
    desse fluxo no pipeline continua pendente da liberacao de 2027.
    """
    require_hml()
    year = CURRENT_SEASON if season is None else int(season)
    if year != CURRENT_SEASON:
        raise RuntimeError("Temporada diverge de CURRENT_SEASON")
    rendered = render_seasonal_views(year, phase)
    if not execute:
        return [name for name, _ in rendered]

    require_open_season_write(year, f"VIEWS {phase.upper()}")

    # Antes de qualquer DDL, exige calendario 2027 valido em raw_matches.
    from brasileirao_bi.etl.curated import validate_curated_inputs
    validate_curated_inputs(client)

    # Exige que a camada transform tenha sido processada para o ano.
    if phase == "pre":
        needed = [
            f"agg_team_season_{year}", f"agg_form_{year}",
            model_table_name("fact_matches_running", year),
            model_table_name("fact_projection_matches", year),
            model_table_name("fact_projection_micro", year),
            model_table_name("matches_enriched", year),
        ]
    else:
        needed = [
            f"monte_carlo_results_{year}",
            f"vw_monte_carlo_matches_{year}",
            f"vw_league_projection_{year}",
        ]
    for name in needed:
        client.get_table(table_id(name))  # so leitura; erro antes de criar views
    # Evita criar views vazias ao apontar para dados da temporada anterior.
    if phase == "pre":
        checks = (
            (f"agg_team_season_{year}", "team_id", 20),
            (model_table_name("fact_matches_running", year), "team_id", 20),
            (model_table_name("fact_projection_micro", year), "team_id", 20),
            (model_table_name("matches_enriched", year), "team_id", 20),
        )
        for name, col, minimum in checks:
            query = (
                f"SELECT COUNT(DISTINCT {col}) AS total "
                f"FROM `{table_id(name)}` WHERE season = {year}"
            )
            observed = int(next(iter(client.query(query).result())).total)
            if observed != minimum:
                raise RuntimeError(
                    f"Tabela {name}: clubes={observed}; esperado={minimum} "
                    f"para {year}. Views bloqueadas."
                )
        # Conferir granularidade das facts usadas para as views.
        cardinalities = (
            (model_table_name("matches_enriched", year), 760),
            (model_table_name("fact_matches_running", year), 760),
            (model_table_name("fact_projection_micro", year), 20),
            (f"agg_team_season_{year}", 20),
        )
        for name, expected in cardinalities:
            query = (
                f"SELECT COUNT(*) AS total FROM `{table_id(name)}` "
                f"WHERE season = {year}"
            )
            observed = int(next(iter(client.query(query).result())).total)
            if observed != expected:
                raise RuntimeError(
                    f"Tabela {name}: linhas={observed}; esperado={expected}. "
                    "Views bloqueadas."
                )
        # Cada partida nao terminada gera duas projecoes.
        q = f"""
        SELECT
          (SELECT COUNT(*) FROM `{table_id(model_table_name('fact_projection_matches', year))}`
           WHERE season={year}) AS projected_rows,
          (SELECT 2*COUNTIF(status != 'FINISHED')
           FROM `{table_id('raw_matches')}`
           WHERE season={year}) AS expected_rows
        """
        row = next(iter(client.query(q).result()))
        if int(row.projected_rows) != int(row.expected_rows):
            raise RuntimeError(
                f"Projecoes: {row.projected_rows} linhas, "
                f"esperadas {row.expected_rows}. Views bloqueadas."
            )

    for name, sql in rendered:
        run_query(client, sql, name)
        print(f"OK: {name}")
    return [name for name, _ in rendered]


def run_seasonal_analytics(
    client: bigquery.Client,
    season: int | None = None,
    n_sims: int = 10000,
    seed: int = 42,
    *,
    execute: bool = False,
) -> list[str]:
    """Orquestra as dependencias na ordem correta.

    execute=False: retorna o plano de views sem acesso ao BigQuery.
    execute=True: HML, valida calendario, cria views pre, roda MC e views post.
    Nao chamado pelo pipeline legado enquanto 2027 nao estiver homologado.
    """
    require_hml()
    year = CURRENT_SEASON if season is None else int(season)
    if year != CURRENT_SEASON:
        raise RuntimeError("Temporada diverge de CURRENT_SEASON")
    pre = run_seasonal_views_layer(client, year, phase="pre", execute=False)
    post = run_seasonal_views_layer(client, year, phase="post", execute=False)
    if not execute:
        return pre + [f"monte_carlo_results_{year}",
                      f"monte_carlo_position_distribution_{year}"] + post

    require_open_season_write(year, "ANALYTICS INTEGRADO")

    # A funcao de views faz os prechecks ANTES da primeira escrita.
    run_seasonal_views_layer(client, year, phase="pre", execute=True)
    from brasileirao_bi.etl.monte_carlo import run_monte_carlo
    run_monte_carlo(client, season=year, n_sims=n_sims, seed=seed)
    run_seasonal_views_layer(client, year, phase="post", execute=True)
    return pre + [f"monte_carlo_results_{year}",
                  f"monte_carlo_position_distribution_{year}"] + post
