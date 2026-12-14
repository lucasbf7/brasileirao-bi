"""Valida SQL REAL das 2 views pos-Monte-Carlo usando snapshot QA rodada 19.

Nenhuma escrita no BigQuery: as 20 linhas de Monte Carlo e as 20 linhas da
classificacao parcial sao injetadas por parametros de consulta JSON STRING.
Os SQLs originais de sql/seasonal/ sao usados sem alteracao dos arquivos.

Executar em HML, na raiz do repositorio:
  python scripts/run_monte_carlo_round19_views_qa.py --sims 2000 --seed 42

Dependencias:
  scripts/run_monte_carlo_round19_qa.py (teste previamente aprovado)
  sql/seasonal/monte_carlo_summary.sql e monte_carlo_neighbors.sql
"""
from __future__ import annotations

import argparse
import json
import re

import numpy as np
import pandas as pd
from google.cloud import bigquery

from brasileirao_bi.bq.client import get_bq_client, table_id
from brasileirao_bi.etl.monte_carlo import run_simulations
from brasileirao_bi.etl.views import render_seasonal_views
from run_monte_carlo_round19_qa import (
    YEAR, DETERMINISTIC, EXPECTED_ENV,
    guard, check_snapshot, read_standings_at_cutoff,
    read_future_fixtures, validate_distribution,
)

HEADER = re.compile(
    r"^\s*CREATE\s+OR\s+REPLACE\s+VIEW\s+`[^`]+`\s+AS\s+",
    flags=re.IGNORECASE | re.DOTALL,
)


def view_body(ddl: str, name: str) -> str:
    if HEADER.match(ddl) is None:
        raise RuntimeError(f"DDL da view fora do padrao: {name}")
    return HEADER.sub("", ddl, count=1).strip().rstrip(";")


def replace_once(sql: str, old: str, new: str) -> str:
    observed = sql.count(old)
    if observed != 1:
        raise RuntimeError(
            f"Referencia esperada uma vez, encontrada {observed}: {old}"
        )
    return sql.replace(old, new, 1)


def qa_json_records(df: pd.DataFrame, required: tuple[str, ...]) -> list[str]:
    missing = sorted(set(required) - set(df.columns))
    if missing:
        raise RuntimeError(f"Colunas ausentes para CTE QA: {missing}")
    # Pandas serializa numpy.int64/float64 e strings, sem schema ambíguo no BQ.
    rows = json.loads(df[list(required)].to_json(orient="records", force_ascii=False))
    if len(rows) != 20:
        raise RuntimeError(f"Esperadas 20 linhas de QA; recebidas {len(rows)}")
    return [json.dumps(r, ensure_ascii=False, separators=(",", ":")) for r in rows]


def prepare_queries() -> tuple[str, str]:
    post_views = dict(render_seasonal_views(YEAR, "post"))
    summary_name = f"vw_monte_carlo_summary_{YEAR}"
    neighbors_name = f"vw_monte_carlo_neighbors_{YEAR}"
    summary = view_body(post_views[summary_name], summary_name)
    neighbors = view_body(post_views[neighbors_name], neighbors_name)

    summary = replace_once(
        summary, f"`{table_id(f'monte_carlo_results_{YEAR}')}`", "qa_mc"
    )
    summary = replace_once(
        summary, f"`{table_id(f'agg_team_season_{YEAR}')}`", "qa_standings"
    )
    summary = replace_once(
        summary, f"`{table_id(f'vw_league_projection_{YEAR}')}`", "qa_lp"
    )
    neighbors = replace_once(
        neighbors, f"`{table_id(summary_name)}`", "qa_summary"
    )

    # Simulacao QA na memoria, convertida em linhas de consulta sem upload.
    prefix = f"""
    WITH qa_mc AS (
      SELECT
        CAST(JSON_VALUE(j, '$.season') AS INT64) AS season,
        CAST(JSON_VALUE(j, '$.team_id') AS INT64) AS team_id,
        JSON_VALUE(j, '$.team_name') AS team_name,
        JSON_VALUE(j, '$.team_short_name') AS team_short_name,
        JSON_VALUE(j, '$.team_abbr') AS team_abbr,
        CAST(JSON_VALUE(j, '$.avg_final_points') AS FLOAT64) AS avg_final_points,
        CAST(JSON_VALUE(j, '$.avg_final_position') AS FLOAT64) AS avg_final_position,
        CAST(JSON_VALUE(j, '$.prob_titulo') AS FLOAT64) AS prob_titulo,
        CAST(JSON_VALUE(j, '$.prob_g4') AS FLOAT64) AS prob_g4,
        CAST(JSON_VALUE(j, '$.prob_g6') AS FLOAT64) AS prob_g6,
        CAST(JSON_VALUE(j, '$.prob_sulamericana') AS FLOAT64) AS prob_sulamericana,
        CAST(JSON_VALUE(j, '$.prob_rebaixamento') AS FLOAT64) AS prob_rebaixamento,
        CAST(JSON_VALUE(j, '$.n_sims') AS INT64) AS n_sims
      FROM UNNEST(@mc_rows) AS j
    ),
    qa_standings AS (
      SELECT
        CAST(JSON_VALUE(j, '$.season') AS INT64) AS season,
        CAST(JSON_VALUE(j, '$.team_id') AS INT64) AS team_id,
        CAST(JSON_VALUE(j, '$.points') AS INT64) AS points,
        CAST(JSON_VALUE(j, '$.wins') AS INT64) AS wins,
        CAST(JSON_VALUE(j, '$.goal_diff') AS INT64) AS goal_diff,
        CAST(JSON_VALUE(j, '$.goals_for') AS INT64) AS goals_for
      FROM UNNEST(@standing_rows) AS j
    ),
    qa_lp AS (
      SELECT
        b.season,
        b.team_id,
        RANK() OVER (
          ORDER BY s.points DESC, s.wins DESC, s.goal_diff DESC,
                   s.goals_for DESC, s.team_id
        ) AS posicao_atual,
        RANK() OVER (
          ORDER BY b.projected_points_total DESC, b.team_id
        ) AS posicao_projetada,
        b.projected_points_total AS pontos_projetados,
        b.projected_ppj_total AS ppj_estimado
      FROM `{table_id(DETERMINISTIC)}` b
      JOIN qa_standings s ON s.team_id=b.team_id AND s.season=b.season
      WHERE b.season={YEAR}
    ),
    qa_summary AS (
    {summary}
    )
    """
    summary_sql = prefix + "\nSELECT * FROM qa_summary ORDER BY team_id"

    # Reutiliza o SQL real da view de vizinhos. Somente adapta o WITH externo
    # para incluir as CTEs QA e a view anterior, sem criar nenhuma view.
    match = re.match(r"^\s*WITH\s+", neighbors, flags=re.IGNORECASE)
    if match is None:
        raise RuntimeError("View de vizinhos mudou: esperado WITH base AS (...)")
    neighbors_sql = prefix + ",\n" + neighbors[match.end():]
    return summary_sql, neighbors_sql


def query_df(client, sql: str, parameters: list) -> pd.DataFrame:
    if not sql.lstrip().upper().startswith("WITH"):
        raise RuntimeError("QA permite somente SELECT/WITH")
    configuration = bigquery.QueryJobConfig(
        query_parameters=parameters,
        maximum_bytes_billed=1024**3,  # limite de 1 GiB na HML
        use_query_cache=False,
    )
    dry = bigquery.QueryJobConfig(
        query_parameters=parameters,
        dry_run=True,
        use_query_cache=False,
    )
    client.query(sql, job_config=dry, location=EXPECTED_ENV["BQ_LOCATION"])
    return client.query(
        sql, job_config=configuration, location=EXPECTED_ENV["BQ_LOCATION"]
    ).to_dataframe(create_bqstorage_client=False)


def validate_post_views(summary: pd.DataFrame, neighbors: pd.DataFrame,
                        simulated: pd.DataFrame, standings: pd.DataFrame,
                        n_sims: int) -> None:
    if len(summary) != 20 or summary["team_id"].nunique() != 20:
        raise RuntimeError("View summary deveria retornar 20 clubes distintos")
    if summary["posicao_atual"].isna().any():
        raise RuntimeError("View summary: posicao_atual ausente")
    if set(summary["posicao_atual"].astype(int)) != set(range(1, 21)):
        raise RuntimeError("View summary: nao ha uma posicao por clube")
    if not summary["n_sims"].eq(n_sims).all():
        raise RuntimeError("View summary: n_sims inconsistente")
    for key, expected in (
        ("prob_titulo", 1), ("prob_g4", 4), ("prob_g6", 6),
        ("prob_sulamericana", 6), ("prob_rebaixamento", 4),
    ):
        if not np.isclose(summary[key].sum(), expected, atol=1e-7):
            raise RuntimeError(f"View summary: {key} nao fecha em {expected}")
    expected_mc = simulated.set_index("team_id")["avg_final_points"]
    returned_mc = summary.set_index("team_id")["avg_final_points"]
    if set(expected_mc.index) != set(returned_mc.index):
        raise RuntimeError("View summary: IDs distintos da simulacao")
    if not np.allclose(
        expected_mc.sort_index().to_numpy(),
        returned_mc.sort_index().to_numpy(), atol=1e-5,
    ):
        raise RuntimeError("View summary: pontos MC divergem da simulacao")
    if summary[["pontos_atuais", "pontos_projetados", "ppj_estimado",
                "posicao_projetada"]].isna().any().any():
        raise RuntimeError("View summary: JOIN com classificacao ou projecao falhou")
    expected_points = standings.set_index("team_id")["points"]
    returned_points = summary.set_index("team_id")["pontos_atuais"]
    if not np.allclose(
        expected_points.sort_index().to_numpy(),
        returned_points.sort_index().to_numpy(), atol=1e-9,
    ):
        raise RuntimeError("View summary: pontos atuais divergiram do snapshot QA")
    if len(neighbors) != 94:
        raise RuntimeError(f"View neighbors: esperadas 94 linhas, obtidas {len(neighbors)}")
    if neighbors[["anchor_team_id", "team_id", "anchor_posicao_atual",
                  "posicao_atual"]].isna().any().any():
        raise RuntimeError("View neighbors: JOIN gerou valores nulos")
    if not (neighbors["anchor_posicao_atual"] -
            neighbors["posicao_atual"]).abs().le(2).all():
        raise RuntimeError("View neighbors: clube fora do raio de 2 posicoes")
    if neighbors[["anchor_team_id", "team_id"]].duplicated().any():
        raise RuntimeError("View neighbors: pares repetidos")
    if neighbors["anchor_team_id"].nunique() != 20:
        raise RuntimeError("View neighbors: nem todos os clubes sao ancora")
    print("[OK] vw_monte_carlo_summary: 20 clubes; MC e classificacao QA coerentes")
    print("[OK] vw_monte_carlo_neighbors: 94 pares; 20 ancoras; raio +/-2")


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--sims", type=int, default=2000)
    p.add_argument("--seed", type=int, default=42)
    args = p.parse_args()
    if not 1 <= args.sims <= 10000:
        raise ValueError("--sims deve estar entre 1 e 10000")
    guard()
    client = get_bq_client()
    print("\n=== QA: VIEWS POS-MONTE-CARLO / RODADA 19 ===")
    check_snapshot(client)
    current = read_standings_at_cutoff(client)
    fixtures = read_future_fixtures(client)
    sim, dist = run_simulations(
        current, fixtures, n_sims=args.sims, seed=args.seed, season=YEAR
    )
    validate_distribution(sim, dist, args.sims, current)
    mc_columns = (
        "season", "team_id", "team_name", "team_short_name", "team_abbr",
        "avg_final_points", "avg_final_position", "prob_titulo", "prob_g4",
        "prob_g6", "prob_sulamericana", "prob_rebaixamento", "n_sims",
    )
    standing_columns = ("season", "team_id", "points", "wins", "goal_diff", "goals_for")
    parameters = [
        bigquery.ArrayQueryParameter("mc_rows", "STRING", qa_json_records(sim, mc_columns)),
        bigquery.ArrayQueryParameter("standing_rows", "STRING", qa_json_records(current, standing_columns)),
    ]
    summary_sql, neighbors_sql = prepare_queries()
    print("\n[1/2] Validando SQL real de vw_monte_carlo_summary (sem CREATE VIEW)...")
    summary = query_df(client, summary_sql, parameters)
    print("[2/2] Validando SQL real de vw_monte_carlo_neighbors (sem CREATE VIEW)...")
    neighbors = query_df(client, neighbors_sql, parameters)
    validate_post_views(summary, neighbors, sim, current, args.sims)
    print("[OK] Os dois SQLs de saida passaram na HML, com dados reais da rodada 19.")
    print("[OK] Todas as operacoes no BigQuery foram SELECT ou dry-run.")
    print("[OK] Nenhuma tabela, view ou registro operacional foi alterado.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
