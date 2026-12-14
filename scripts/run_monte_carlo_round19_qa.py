"""Monte Carlo real da rodada 19/2026, usando apenas entradas QA da HML.

Somente SELECT no BigQuery. A simulacao e feita em memoria, sem criar ou
substituir tabelas, views ou resultados existentes.

Uso (na raiz do repositorio):
    .\\scripts\\env.hml.ps1
    python scripts/run_monte_carlo_round19_qa.py --sims 2000

Sources:
- qa_matches_2026_round19: resultados conhecidos ate a rodada 19
- qa_round19_fact_projection_matches_prior_alpha0: partidas futuras previstas
- agg_team_season_hist_2026: APENAS avaliacao final do backtest
- qa_round19_fact_projection_micro_prior_alpha0: APENAS baseline comparativo
"""
from __future__ import annotations

import argparse
import os

import numpy as np
import pandas as pd

from brasileirao_bi.bq.client import get_bq_client, table_id
from brasileirao_bi.config.environment import require_hml
from brasileirao_bi.config.seasons import CURRENT_SEASON
from brasileirao_bi.etl.monte_carlo import run_simulations

YEAR = 2026
EXPECTED_ENV = {
    "GCP_PROJECT_ID": "brasileirao-bi-analytics",
    "BQ_DATASET": "brasileirao_bi_hml",
    "BQ_LOCATION": "southamerica-east1",
}
SNAPSHOT = "qa_matches_2026_round19"
PROJECTION = "qa_round19_fact_projection_matches_prior_alpha0"
DETERMINISTIC = "qa_round19_fact_projection_micro_prior_alpha0"
FINAL = "agg_team_season_hist_2026"
TEAMS = "dim_teams_latest"


def guard() -> None:
    require_hml()
    for key, expected in EXPECTED_ENV.items():
        got = os.getenv(key)
        print(f"{key}: {got!r}")
        if got != expected:
            raise RuntimeError(f"BLOQUEADO: {key} deveria ser {expected!r}")
    if CURRENT_SEASON != YEAR:
        raise RuntimeError(
            f"Este backtest e exclusivo de {YEAR}; "
            f"CURRENT_SEASON={CURRENT_SEASON}."
        )


def query_df(client, sql: str) -> pd.DataFrame:
    # Consultas SELECT apenas; sem DDL, DML nem WRITE_TRUNCATE.
    if not sql.lstrip().upper().startswith(("SELECT", "WITH")):
        raise RuntimeError("Somente SELECT e WITH sao permitidos no QA")
    return client.query(sql, location=EXPECTED_ENV["BQ_LOCATION"]).to_dataframe(
        create_bqstorage_client=False
    )


def check_snapshot(client) -> None:
    df = query_df(client, f"""
        SELECT COUNT(*) AS total,
               COUNT(DISTINCT match_id) AS partidas_unicas,
               COUNTIF(status='FINISHED') AS jogadas,
               COUNTIF(status!='FINISHED') AS futuras,
               COUNTIF(status='FINISHED' AND
                 (goals_home IS NULL OR goals_away IS NULL)) AS placares_ausentes
        FROM `{table_id(SNAPSHOT)}` WHERE season={YEAR}
    """)
    row = df.iloc[0].to_dict()
    print("Snapshot:", row)
    if (int(row["total"]), int(row["partidas_unicas"]),
        int(row["jogadas"]), int(row["futuras"]),
        int(row["placares_ausentes"])) != (380, 380, 190, 190, 0):
        raise RuntimeError("Snapshot nao representa exatamente o corte 190/190")

    df = query_df(client, f"""
      SELECT COUNT(*) AS linhas, COUNT(DISTINCT match_id) AS partidas,
             COUNTIF(is_home) AS mandantes,
             COUNTIF(NOT is_home) AS visitantes,
             COUNTIF(expected_result_bucket IS NULL) AS buckets_nulos,
             COUNTIF(status='FINISHED') AS partidas_indevidas
      FROM `{table_id(PROJECTION)}` WHERE season={YEAR}
    """)
    row = df.iloc[0].to_dict()
    print("Projecoes futuras:", row)
    if tuple(int(row[k]) for k in (
        "linhas", "partidas", "mandantes", "visitantes",
        "buckets_nulos", "partidas_indevidas"
    )) != (380, 190, 190, 190, 0, 0):
        raise RuntimeError("A fonte de previsoes nao e o QA das 190 partidas futuras")

    df = query_df(client, f"""
      SELECT COUNT(*) AS vazamento
      FROM `{table_id(PROJECTION)}` p
      JOIN `{table_id(SNAPSHOT)}` m USING(season, match_id)
      WHERE p.season={YEAR} AND m.status='FINISHED'
    """)
    if int(df.loc[0, "vazamento"]) != 0:
        raise RuntimeError("VAZAMENTO: previsao QA inclui partida ja disputada")


def read_standings_at_cutoff(client) -> pd.DataFrame:
    # NAO usar agg_team_season_2026: ela representa o final da temporada.
    df = query_df(client, f"""
      WITH todos AS (
          SELECT home_team_id AS team_id
            FROM `{table_id(SNAPSHOT)}` WHERE season={YEAR}
          UNION DISTINCT
          SELECT away_team_id AS team_id
            FROM `{table_id(SNAPSHOT)}` WHERE season={YEAR}
      ),
      resultados AS (
          SELECT home_team_id AS team_id,
             IF(goals_home>goals_away,3,IF(goals_home=goals_away,1,0)) AS pts,
             IF(goals_home>goals_away,1,0) AS win,
             goals_home-goals_away AS gd,
             goals_home AS gf
            FROM `{table_id(SNAPSHOT)}`
           WHERE season={YEAR} AND status='FINISHED'
          UNION ALL
          SELECT away_team_id AS team_id,
             IF(goals_away>goals_home,3,IF(goals_away=goals_home,1,0)) AS pts,
             IF(goals_away>goals_home,1,0) AS win,
             goals_away-goals_home AS gd,
             goals_away AS gf
            FROM `{table_id(SNAPSHOT)}`
           WHERE season={YEAR} AND status='FINISHED'
      )
      SELECT {YEAR} AS season, t.team_id,
             d.team_name, d.team_short_name, d.team_abbr,
             COUNT(r.team_id) AS games_played,
             COALESCE(SUM(r.pts),0) AS points,
             COALESCE(SUM(r.win),0) AS wins,
             COALESCE(SUM(r.gd),0) AS goal_diff,
             COALESCE(SUM(r.gf),0) AS goals_for
        FROM todos t
        LEFT JOIN resultados r ON r.team_id=t.team_id
        LEFT JOIN `{table_id(TEAMS)}` d ON d.team_id=t.team_id
       GROUP BY t.team_id, d.team_name, d.team_short_name, d.team_abbr
       ORDER BY t.team_id
    """)
    if len(df) != 20 or df["team_id"].nunique() != 20:
        raise RuntimeError("Classificacao parcial exige 20 clubes distintos")
    if df["games_played"].isna().any() or not df["games_played"].eq(19).all():
        raise RuntimeError("Classificacao nao corresponde a 19 jogos por clube")
    if df[["team_name", "team_short_name", "team_abbr"]].isna().any().any():
        raise RuntimeError("Metadados de algum clube estao ausentes")
    if int(df["games_played"].sum()) != 380:
        raise RuntimeError("Contagem de jogos por clube inconsistente")
    print("Classificacao inicial: 20 clubes x 19 jogos (snapshot, nao resultado final)")
    return df


def read_future_fixtures(client) -> pd.DataFrame:
    # Reproduz a coerencia de resultados da view sazonal, mas le a projecao QA.
    df = query_df(client, f"""
      WITH base AS (
        SELECT season, match_id, matchday, match_date, status,
               team_id, team_name, team_short_name, team_abbr,
               opponent_team_id, opp_team_name, opp_team_short_name,
               opp_team_abbr, is_home,
               expected_result_bucket AS bucket,
               expected_points
          FROM `{table_id(PROJECTION)}`
         WHERE season={YEAR} AND status!='FINISHED'
      ),
      paired AS (
        SELECT a.*, b.bucket AS other_bucket,
          CASE
            WHEN a.bucket = b.bucket THEN 'Empate'
            WHEN a.bucket = 'Empate' AND b.bucket = 'Derrota' THEN 'Vitória'
            WHEN a.bucket = 'Empate' AND b.bucket = 'Vitória' THEN 'Derrota'
            ELSE a.bucket
          END AS coherent_bucket
        FROM base a
        LEFT JOIN base b
          ON b.season=a.season AND b.match_id=a.match_id
         AND b.team_id=a.opponent_team_id
      )
      SELECT h.season, h.match_id, h.matchday, h.match_date,
             h.team_id AS home_team_id,
             h.team_name AS home_team_name,
             h.team_short_name AS home_team_short_name,
             h.team_abbr AS home_team_abbr,
             a.team_id AS away_team_id,
             a.team_name AS away_team_name,
             a.team_short_name AS away_team_short_name,
             a.team_abbr AS away_team_abbr,
             h.coherent_bucket AS home_expected_result,
             a.coherent_bucket AS away_expected_result,
             h.expected_points AS home_expected_points,
             a.expected_points AS away_expected_points
        FROM paired h
        JOIN paired a
          ON a.season=h.season AND a.match_id=h.match_id
         AND a.team_id=h.opponent_team_id
         AND a.is_home=FALSE
       WHERE h.is_home=TRUE
       ORDER BY h.matchday, h.match_id
    """)
    if len(df) != 190 or df["match_id"].nunique() != 190:
        raise RuntimeError("Precisamos de 190 partidas futuras distintas")
    if df[["home_team_id", "away_team_id", "home_expected_result",
           "away_expected_result"]].isna().any().any():
        raise RuntimeError("Partidas com lado ou resultado esperado ausente")
    values = {"Vitória", "Empate", "Derrota"}
    if not set(df["home_expected_result"]).issubset(values) or not set(
        df["away_expected_result"]
    ).issubset(values):
        raise RuntimeError("Buckets desconhecidos: conferir transformacao QA")
    participants = pd.concat([df["home_team_id"], df["away_team_id"]])
    if participants.nunique() != 20 or len(participants) != 380:
        raise RuntimeError("Participantes dos jogos restantes inconsistentes")
    if (participants.value_counts() != 19).any():
        raise RuntimeError("Cada clube precisa ter 19 jogos restantes")
    print("Partidas restantes: 190 jogos, mandante/visitante e buckets coerentes")
    return df


def validate_distribution(summary: pd.DataFrame, distribution: pd.DataFrame,
                          n_sims: int, standings: pd.DataFrame) -> None:
    if len(summary) != 20 or summary["team_id"].nunique() != 20:
        raise AssertionError("Simulacao nao gerou 20 clubes distintos")
    if set(summary["team_id"]) != set(standings["team_id"]):
        raise AssertionError("IDs simulados diferem dos clubes do snapshot")
    if distribution.empty or not distribution["final_position"].between(1,20).all():
        raise AssertionError("Distribuicao de colocacoes invalida")
    totals_by_team = distribution.groupby("team_id")["sim_count"].sum()
    totals_by_position = distribution.groupby("final_position")["sim_count"].sum()
    if not totals_by_team.eq(n_sims).all() or len(totals_by_team) != 20:
        raise AssertionError("Probabilidades nao fecham por clube")
    if not totals_by_position.eq(n_sims).all() or len(totals_by_position) != 20:
        raise AssertionError("Posicoes nao fecham por simulacao")
    for field, expected in (("prob_titulo",1),("prob_g4",4),
                            ("prob_g6",6),("prob_sulamericana",6),
                            ("prob_rebaixamento",4)):
        if not np.isclose(summary[field].sum(), expected, atol=1e-7):
            raise AssertionError(f"Soma inconsistente das probabilidades: {field}")
    m = summary.merge(standings[["team_id", "points"]], on="team_id", validate="one_to_one")
    if not ((m["avg_final_points"] >= m["points"] - 1e-9) &
            (m["avg_final_points"] <= m["points"] + 3*19 + 1e-9)).all():
        raise AssertionError("Projecao do MC excedeu limites possiveis de pontos")
    print("[OK] 20 clubes, 20 posicoes e distribuicoes fechadas em n_sims")


def evaluate(client, summary: pd.DataFrame, standings: pd.DataFrame) -> None:
    final = query_df(client, f"""
      SELECT team_id, points AS actual_final
      FROM `{table_id(FINAL)}` WHERE season={YEAR}
    """)
    deterministic = query_df(client, f"""
      SELECT team_id, projected_points_total_adj AS deterministic_points
      FROM `{table_id(DETERMINISTIC)}` WHERE season={YEAR}
    """)
    if len(final) != 20 or len(deterministic) != 20:
        raise RuntimeError("Resultado final/baseline nao contem 20 clubes")
    joined = (summary[["team_id", "team_name", "avg_final_points"]]
              .merge(final, on="team_id", validate="one_to_one")
              .merge(deterministic, on="team_id", validate="one_to_one")
              .merge(standings[["team_id", "points", "games_played"]],
                     on="team_id", validate="one_to_one"))
    if len(joined) != 20:
        raise RuntimeError("Avaliacao incompleta: menos de 20 clubes")
    joined["pace"] = joined["points"] / joined["games_played"] * 38
    print("\n=== COMPARACAO COM RESULTADO FINAL (AVALIACAO APENAS) ===")
    for label, field in (("Monte Carlo", "avg_final_points"),
                         ("Deterministico prior", "deterministic_points"),
                         ("Ritmo primeiro turno", "pace")):
        delta = joined[field] - joined["actual_final"]
        mae = delta.abs().mean()
        rmse = np.sqrt((delta**2).mean())
        bias = delta.mean()
        print(f"{label:24s} MAE={mae:.3f} RMSE={rmse:.3f} vies={bias:+.3f}")
    print("\nDestaques (MC, deterministico, real):")
    for name in ("Chapecoense AF", "Clube do Remo"):
        r = joined.loc[joined["team_name"] == name]
        if len(r) == 1:
            x = r.iloc[0]
            print(f"  {name}: MC={x.avg_final_points:.2f}; "
                  f"deterministico={x.deterministic_points:.2f}; "
                  f"real={x.actual_final:.0f}")
    worst = joined.assign(error=(joined["avg_final_points"]-
                                joined["actual_final"]).abs())
    print("\nCinco maiores erros do MC:")
    for _, row in worst.nlargest(5,"error").iterrows():
        print(f"  {row.team_name}: estimado={row.avg_final_points:.2f}; "
              f"real={row.actual_final:.0f}; erro={row.error:.2f}")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--sims", type=int, default=2000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    if not 1 <= args.sims <= 10000:
        raise ValueError("--sims deve estar entre 1 e 10000")
    guard()
    client = get_bq_client()
    for table in (SNAPSHOT, PROJECTION, DETERMINISTIC, FINAL, TEAMS):
        client.get_table(table_id(table))
    print("\n=== MC QA RODADA 19 / 2026 ===")
    check_snapshot(client)
    standings = read_standings_at_cutoff(client)
    fixtures = read_future_fixtures(client)
    print(f"\nSimulando {args.sims} temporadas; seed={args.seed}...")
    summary, distribution = run_simulations(
        standings, fixtures, n_sims=args.sims, seed=args.seed, season=YEAR,
    )
    validate_distribution(summary, distribution, args.sims, standings)
    evaluate(client, summary, standings)
    print("\n[OK] Monte Carlo QA concluido.")
    print("[OK] Dados da rodada 19 foram usados como estado inicial.")
    print("[OK] BigQuery utilizado somente para SELECT; nenhuma tabela/view criada.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
