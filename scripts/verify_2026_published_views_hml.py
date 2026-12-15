"""Auditoria READ-ONLY das 12 views PRE publicadas na HML e inventario do MC 2026.

Executar na raiz do repositorio:
    .\\scripts\\env.hml.ps1
    python scripts/verify_2026_published_views_hml.py

Nao cria ou altera objetos, nao inicia simulacoes e nao acessa PRD.
"""
from __future__ import annotations

import os
import sys

EXPECTED_ENV = {
    "GCP_PROJECT_ID": "brasileirao-bi-analytics",
    "BQ_DATASET": "brasileirao_bi_hml",
    "BQ_LOCATION": "southamerica-east1",
}
MAX_BYTES_BILLED = 1024**3

# Esperados para a temporada 2026 CONCLUIDA. Se 2026 fosse um snapshot
# intermediario, estes totais nao representariam o estado esperado.
VIEW_COUNTS = [
    ("vw_dim_teams_2026", 20, True),
    ("vw_projection_by_match_2026", 0, False),
    ("vw_future_matches_next5_2026", 0, False),
    ("vw_league_ppj_avg_2026", 1, False),
    ("vw_league_projection_2026", 20, True),
    ("vw_team_form_2026", 20, True),
    ("vw_team_trend_2026", 20, True),
    ("vw_team_trend_matchday_base_2026", 760, True),
    ("vw_team_trend_matchday_2026", 760, True),
    ("vw_points_real_vs_projected_2026", 760, True),
    ("vw_over_under_achievers_2026", 20, True),
    ("vw_monte_carlo_matches_2026", 0, False),
]


def main() -> int:
    for key, expected in EXPECTED_ENV.items():
        actual = os.environ.get(key)
        print(f"{key} = {actual!r}")
        if actual != expected:
            raise RuntimeError(f"BLOQUEADO: {key} inesperado")

    from google.cloud import bigquery
    from brasileirao_bi.bq.client import get_bq_client
    from brasileirao_bi.config.seasons import CURRENT_SEASON

    if CURRENT_SEASON != 2026:
        raise RuntimeError(f"BLOQUEADO: temporada efetiva {CURRENT_SEASON}, esperado 2026")
    client = get_bq_client()
    if client.project != EXPECTED_ENV["GCP_PROJECT_ID"]:
        raise RuntimeError(f"BLOQUEADO: projeto do cliente {client.project}")

    prefix = f'{EXPECTED_ENV["GCP_PROJECT_ID"]}.{EXPECTED_ENV["BQ_DATASET"]}'
    config = bigquery.QueryJobConfig(maximum_bytes_billed=MAX_BYTES_BILLED)

    def select(sql: str):
        if not sql.lstrip().upper().startswith("SELECT"):
            raise RuntimeError("BLOQUEADO: apenas SELECT")
        return list(client.query(
            sql, location=EXPECTED_ENV["BQ_LOCATION"], job_config=config
        ).result())

    objects = {
        row.table_name: (row.table_type, row.creation_time)
        for row in select(f"""
            SELECT table_name, table_type, creation_time
            FROM `{prefix}.INFORMATION_SCHEMA.TABLES`
        """)
    }

    print("\n=== 1. VIEWS PRE 2026 PUBLICADAS ===")
    failures = []
    for name, expected_count, check_clubs in VIEW_COUNTS:
        entry = objects.get(name)
        if entry is None or entry[0] != "VIEW":
            print(f"[FAIL] {name}: nao existe como VIEW (observado: {entry})")
            failures.append(name)
            continue
        col = ", COUNT(DISTINCT team_id) AS clubes" if check_clubs else ""
        row = select(f"SELECT COUNT(*) AS linhas{col} FROM `{prefix}.{name}`")[0]
        actual = int(row.linhas)
        clubs = int(row.clubes) if check_clubs else None
        expected_clubs = 20 if check_clubs else None
        ok = actual == expected_count and (not check_clubs or clubs == expected_clubs)
        status = "OK" if ok else "FAIL"
        club_text = f"; clubes={clubs}" if check_clubs else ""
        print(f"[{status}] {name}: {actual} linhas{club_text}; esperado={expected_count}")
        if not ok:
            failures.append(name)

    # Conferencia cruzada da view de classificacao com a agg materializada.
    if "vw_league_projection_2026" not in failures:
        row = select(f"""
            SELECT
                COUNT(*) AS clubes,
                COUNTIF(
                  p.jogos_restantes != 0 OR
                  ABS(p.pontos_atuais - a.points) > 0.001 OR
                  ABS(p.pontos_projetados - a.points) > 0.001 OR
                  a.team_id IS NULL
                ) AS inconsistencias
            FROM `{prefix}.vw_league_projection_2026` p
            LEFT JOIN `{prefix}.agg_team_season_2026` a
              ON a.team_id = p.team_id AND a.season = 2026
            WHERE p.season = 2026
        """)[0]
        ok = (row.clubes, row.inconsistencias) == (20, 0)
        print(f"[{'OK' if ok else 'FAIL'}] Classificacao vs agregado final: "
              f"clubes={row.clubes}; inconsistencias={row.inconsistencias}")
        if not ok:
            failures.append("vw_league_projection_2026: divergencias")

    print("\n=== 2. MONTE CARLO 2026: INVENTARIO (NAO PUBLICAR POST AINDA) ===")
    mc_tables = ("monte_carlo_results_2026", "monte_carlo_position_distribution_2026")
    for name in mc_tables:
        meta = objects.get(name)
        if meta is None:
            print(f"[PENDENTE] {name}: ausente")
        else:
            kind, created = meta
            print(f"[INFO] {name}: {kind}; criado_em={created}")

    if objects.get(mc_tables[0], (None,))[0] == "BASE TABLE":
        row = select(f"""
            SELECT COUNT(*) AS linhas,
                   COUNT(DISTINCT m.team_id) AS clubes,
                   COUNT(DISTINCT m.n_sims) AS config_simulacoes,
                   MIN(m.n_sims) AS min_sims,
                   MAX(m.n_sims) AS max_sims,
                   ROUND(AVG(ABS(m.avg_final_points - a.points)), 3) AS mae_vs_fechamento,
                   COUNTIF(a.team_id IS NULL) AS sem_classificacao_final
            FROM `{prefix}.monte_carlo_results_2026` m
            LEFT JOIN `{prefix}.agg_team_season_2026` a
              ON a.team_id = m.team_id AND a.season = m.season
            WHERE m.season = 2026
        """)[0]
        print("[INFO] MC materializado: "
              f"linhas={row.linhas}; clubes={row.clubes}; "
              f"n_sims={row.min_sims}..{row.max_sims}; "
              f"config_simulacoes={row.config_simulacoes}; "
              f"diferenca_media_absoluta_vs_final={row.mae_vs_fechamento}; "
              f"sem_classificacao={row.sem_classificacao_final}")
        print("[AVISO] Comparar MC historico com classificacao final NAO revela o "
              "checkpoint de origem: sem metadados de snapshot, "
              "o momento da simulacao nao pode ser comprovado.")

    print("\n=== 3. DECISAO ===")
    if failures:
        print(f"[FALHA] {len(failures)} contratos de views PRE: {failures}")
        print("[READ ONLY] Nenhuma operacao de escrita executada.")
        return 1
    print("[OK] As 12 views PRE de 2026 respondem com a granularidade esperada.")
    print("[PENDENTE] Views POST: manter bloqueadas ate validar a proveniencia "
          "temporal dos resultados Monte Carlo.")
    print("[READ ONLY] Nenhuma operacao de escrita executada.")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"[ERRO] {type(exc).__name__}: {exc}", file=sys.stderr)
        raise
