"""Auditoria final READ-ONLY do Brasileirão BI em HML.

Executar na raiz do repositorio, apos scripts/env.hml.ps1:
    python scripts/audit_integracao_final_hml.py

Politica:
 - SOMENTE SELECT e metadados; nenhuma criacao, atualizacao, carga ou MERGE.
 - SQL com limite de 1 GiB por consulta.
 - 2027 sem calendario gera PENDENTE, NAO aprovacao de deploy.
 - Nao executa pipeline.py, transform.py, curated.py nem Monte Carlo.
"""
from __future__ import annotations

import os
import re
import sys
from pathlib import Path

from google.cloud import bigquery

EXPECTED_ENV = {
    "GCP_PROJECT_ID": "brasileirao-bi-analytics",
    "BQ_DATASET": "brasileirao_bi_hml",
    "BQ_LOCATION": "southamerica-east1",
}
MAX_BYTES = 1024**3
MODEL_TARGETS = (
    "matches_enriched", "fact_matches_running", "agg_hist_local",
    "agg_hist_adv_local", "agg_form", "agg_opponent_score",
    "dim_future_matches_enriched", "fact_projection_matches",
    "fact_projection_micro",
)


class Audit:
    def __init__(self) -> None:
        self.ok = 0
        self.fail = 0
        self.pending = 0
        self.warn = 0

    def record(self, kind: str, name: str, detail: str = "") -> None:
        if kind == "OK":
            self.ok += 1
        elif kind == "FAIL":
            self.fail += 1
        elif kind == "PENDENTE":
            self.pending += 1
        elif kind == "ATENCAO":
            self.warn += 1
        else:
            raise ValueError(kind)
        print(f"[{kind}] {name}" + (f" — {detail}" if detail else ""))

    def check(self, name: str, condition: bool, detail: str) -> None:
        self.record("OK" if condition else "FAIL", name, detail)

    def run(self, name: str, callback) -> None:
        try:
            callback()
        except Exception as exc:
            self.record("FAIL", name, f"{type(exc).__name__}: {exc}")


def guard_env() -> None:
    for key, expected in EXPECTED_ENV.items():
        actual = os.environ.get(key)
        print(f"{key}: {actual!r}")
        if actual != expected:
            raise RuntimeError(f"BLOQUEADO: {key} incorreto; esperado {expected!r}")
    # A variavel e utilizada por seasons.py. Nao assumir valor via env vazio.
    value = os.environ.get("BRASILEIRAO_CURRENT_SEASON", "2026")
    if not value.isdigit() or int(value) not in (2026, 2027):
        raise RuntimeError("BLOQUEADO: temporada fora do escopo do QA (2026/2027)")
    print(f"BRASILEIRAO_CURRENT_SEASON efetiva: {value}")


def main() -> int:
    guard_env()
    if not (Path("src/brasileirao_bi/etl/pipeline.py").is_file()
            and Path("sql/seasonal").is_dir()):
        raise RuntimeError("Execute na raiz do repositorio brasileirao-bi")

    # Importar o pacote somente DEPOIS da verificacao rigorosa de ambiente.
    from brasileirao_bi.bq.client import get_bq_client, table_id
    from brasileirao_bi.config.seasons import get_model_history_seasons, model_table_name
    from brasileirao_bi.etl.views import render_seasonal_views

    a = Audit()
    print("\n=== 1. CONTRATOS OFFLINE ===")
    a.check("Historico de 2027", get_model_history_seasons(2027) == (2023, 2024, 2025, 2026),
            f"{get_model_history_seasons(2027)}")
    for year in (2026, 2027):
        def check_views(year=year):
            pre = render_seasonal_views(year, "pre")
            post = render_seasonal_views(year, "post")
            names = [name for name, _ in pre + post]
            assert len(pre) == 12 and len(post) == 2 and len(set(names)) == 14
            assert all(name.endswith(f"_{year}") for name in names)
            if year == 2027:
                assert all(not re.search(r"(?<!\d)2026(?!\d)", sql) for _, sql in pre + post)
                assert model_table_name("fact_matches_running", year).endswith("_2027")
            a.record("OK", f"Views {year}", "12 pre, 2 pos, nomes isolados")
        a.run(f"Renderizacao {year}", check_views)

    pipeline = Path("src/brasileirao_bi/etl/pipeline.py").read_text(encoding="utf-8")
    transform = Path("src/brasileirao_bi/etl/transform.py").read_text(encoding="utf-8")
    a.check("Guards da orquestracao", "CLOSED_SEASONS" in pipeline and "require_hml()" in pipeline
            and "run_seasonal_analytics(" in pipeline, "pipeline.py: protecao e ordem integradas")
    a.check("Transform 2027 por plano", "--plan" in transform and 'ordered != ["agg_promoted_prior"]' in transform,
            "plano offline e execucao 2027 restrita ao prior")
    if 'if CURRENT_SEASON != 2026 and ordered != ["agg_promoted_prior"]' in transform:
        a.record("ATENCAO", "Execucao direta de transform", "guard impede 2027, mas `transform --all` de 2026 ainda pode gravar em HML; pipeline fechado NAO equivale a bloqueio de todos os entrypoints")
    a.record("ATENCAO", "Dimensao global", "curated.py ainda recria dim_teams_latest sem sufixo; testar eventual impacto em nomes historicos na transicao para 2027")
    mart = Path("src/brasileirao_bi/etl/transforms/mart.py").read_text(encoding="utf-8")
    if 'if CURRENT_SEASON > 2026 else ""' in mart:
        a.record("ATENCAO", "Filtro temporal em mart.py",
                 "matches_enriched de 2026 nao limita explicitamente o ano da RAW; uma execucao direta apos carga 2027 poderia incluir partidas futuras. Corrigir antes da entrada operacional de 2027")

    print("\n=== 2. BIGQUERY HML (SOMENTE SELECT) ===")
    client = get_bq_client()
    if client.project != EXPECTED_ENV["GCP_PROJECT_ID"]:
        raise RuntimeError(f"Cliente BigQuery apontou para {client.project!r}")

    cfg = bigquery.QueryJobConfig(maximum_bytes_billed=MAX_BYTES, use_query_cache=False)

    def query(sql: str):
        if not sql.lstrip().upper().startswith(("SELECT", "WITH")):
            raise RuntimeError("BLOQUEADO: somente SELECT ou WITH...SELECT")
        # SQLs sao definidos dentro deste arquivo, nunca injetados de entrada do usuario.
        return list(client.query(sql, job_config=cfg, location=EXPECTED_ENV["BQ_LOCATION"]).result())

    def single(sql: str):
        rows = query(sql)
        if len(rows) != 1:
            raise AssertionError(f"Esperada uma linha, retornaram {len(rows)}")
        return rows[0]

    raw_summary = {}

    def audit_raw():
        rows = query(f"""
            SELECT season, COUNT(*) AS matches,
                   COUNT(DISTINCT match_id) AS unique_matches,
                   COUNTIF(status = 'FINISHED') AS finished,
                   COUNTIF(status = 'FINISHED' AND
                     (goals_home IS NULL OR goals_away IS NULL)) AS bad_scores
            FROM `{table_id('raw_matches')}`
            WHERE season BETWEEN 2023 AND 2027
            GROUP BY season ORDER BY season
        """)
        for row in rows:
            raw_summary[int(row.season)] = dict(matches=row.matches, unique=row.unique_matches,
                                                finished=row.finished, bad_scores=row.bad_scores)
        for year in (2023, 2024, 2025, 2026):
            item = raw_summary.get(year, {})
            valid = (item.get("matches") == 380 and item.get("unique") == 380
                     and item.get("finished") == 380 and item.get("bad_scores") == 0)
            a.check(f"RAW {year}", valid, str(item))
        item = raw_summary.get(2027, {"matches": 0})
        if item["matches"] == 0:
            a.record("PENDENTE", "Calendario operacional 2027", "zero partidas; --all deve continuar bloqueado")
        else:
            a.record("ATENCAO", "Calendario 2027 disponivel", f"{item}; executar validacao Curated antes de qualquer escrita")
    a.run("RAW 2023-2027", audit_raw)

    def audit_identity():
        r = single(f"""
          WITH ids AS (
             SELECT DISTINCT CAST(home_team_id AS STRING) AS source_identifier
             FROM `{table_id('raw_matches')}` WHERE season BETWEEN 2023 AND 2026
             UNION DISTINCT
             SELECT DISTINCT CAST(away_team_id AS STRING) AS source_identifier
             FROM `{table_id('raw_matches')}` WHERE season BETWEEN 2023 AND 2026
          ), mappings AS (
             SELECT source_identifier, COUNT(*) AS mapping_rows,
                    COUNT(DISTINCT club_id) AS club_ids
             FROM `{table_id('map_club_identity')}`
             WHERE source_system = 'football_data'
             GROUP BY source_identifier
          )
          SELECT COUNT(*) AS team_ids,
                 COUNTIF(COALESCE(m.mapping_rows, 0) != 1
                    OR COALESCE(m.club_ids, 0) != 1) AS invalid_ids
          FROM ids LEFT JOIN mappings m USING (source_identifier)
        """)
        a.check("Identidade canonica API", r.team_ids >= 20 and r.invalid_ids == 0,
                f"IDs distintos={r.team_ids}; sem correspondencia/duplicados={r.invalid_ids}")
    a.run("Identidades", audit_identity)

    def audit_final_2026():
        r = single(f"""
            SELECT COUNT(*) AS clubs,
                   COUNT(DISTINCT team_id) AS distinct_clubs,
                   SUM(games_played) AS total_played,
                   COUNTIF(games_played != 38) AS invalid_clubs
            FROM `{table_id('agg_team_season_hist_2026')}` WHERE season = 2026
        """)
        valid = (r.clubs == 20 and r.distinct_clubs == 20 and
                 r.total_played == 760 and r.invalid_clubs == 0)
        a.check("Snapshot final 2026", valid,
                f"clubes={r.clubs}; jogos/clube=38; soma jogos={r.total_played}; invalidos={r.invalid_clubs}")
    a.run("Classificacao final 2026", audit_final_2026)

    prior_baselines = {
        2026: {"seasons_used": 18, "promoted_club_seasons": 66,
               "points_on_field": 3016, "games": 2532},
        2027: {"seasons_used": 19, "promoted_club_seasons": 70,
               "points_on_field": 3178, "games": 2684},
    }
    for year, baseline in prior_baselines.items():
        def audit_prior(year=year, baseline=baseline):
            r = single(f"""
                SELECT reference_season, seasons_used, promoted_club_seasons,
                       points_on_field, games, prior_ppj, prior_points_38
                FROM `{table_id(f'agg_promoted_prior_{year}')}`
            """)
            correct = (r.reference_season == year and
                       all(getattr(r, key) == val for key, val in baseline.items())
                       and abs(float(r.prior_ppj) - r.points_on_field / r.games) < 1e-10
                       and abs(float(r.prior_points_38) - 38 * float(r.prior_ppj)) < 1e-8)
            a.check(f"Prior {year}", correct,
                    f"temporadas={r.seasons_used}, campanhas={r.promoted_club_seasons}, ppj={float(r.prior_ppj):.6f}")
        a.run(f"Tabela prior {year}", audit_prior)

    def audit_cut():
        r = single(f"""
            SELECT COUNT(*) AS matches,
                   COUNT(DISTINCT match_id) AS uniques,
                   COUNTIF(status='FINISHED') AS played,
                   COUNTIF(status!='FINISHED') AS future
            FROM `{table_id('qa_matches_2026_round19')}`
            WHERE season=2026
        """)
        a.check("Snapshot rodada 19", (r.matches, r.uniques, r.played, r.future)
                == (380, 380, 190, 190),
                f"partidas={r.matches}, jogadas={r.played}, futuras={r.future}")
    a.run("Corte temporal QA", audit_cut)

    def audit_matchup():
        r = single(f"""
        WITH base AS (
          SELECT
            match_id, team_id, origem_ppj,
            resultado_esperado_matchup,
            CASE
              WHEN ppj_final_previsao >= CASE
                WHEN categoria_matchup = 'Freguês' THEN 1.8
                WHEN categoria_matchup = 'Neutro' THEN 2.0
                WHEN categoria_matchup = 'Carrasco' THEN 2.2
                ELSE 2.0 END THEN 'Vitória'
              WHEN ppj_final_previsao >= 1.2 THEN 'Empate'
              ELSE 'Derrota' END AS recalculated
          FROM `{table_id('qa_round19_dim_future_matches_enriched_prior')}`
          WHERE season=2026
        )
        SELECT COUNT(*) AS qa_rows, COUNT(DISTINCT match_id) AS future_matches,
               COUNT(DISTINCT team_id) AS teams,
               COUNTIF(origem_ppj IN (
                'PRIOR_PROMOVIDO_MAIS_FORMA', 'PRIOR_PROMOVIDO_HISTORICO')) AS prior_rows,
               COUNTIF(resultado_esperado_matchup IS DISTINCT FROM recalculated) AS inconsistent
        FROM base
        """)
        valid = ((r.qa_rows, r.future_matches, r.teams, r.prior_rows, r.inconsistent)
                 == (380, 190, 20, 38, 0))
        a.check("Coerencia prior vs resultado", valid,
                f"linhas={r.qa_rows}; jogos futuros={r.future_matches}; clubes={r.teams}; prior={r.prior_rows}; divergencias={r.inconsistent}")
    a.run("Coerencia de projecao QA", audit_matchup)

    def audit_2027_destinations():
        targets = [f"{base}_2027" for base in MODEL_TARGETS]
        values = ", ".join("'" + name + "'" for name in targets)
        rows = query(f"""
           SELECT table_name FROM `{EXPECTED_ENV['GCP_PROJECT_ID']}.{EXPECTED_ENV['BQ_DATASET']}.INFORMATION_SCHEMA.TABLES`
           WHERE table_name IN ({values})
        """)
        existing = sorted(row.table_name for row in rows)
        if raw_summary.get(2027, {"matches": 0})["matches"] == 0:
            a.check("Isolamento de 2027 sem calendario", len(existing) == 0,
                    f"objetos operacionais criados prematuramente={existing}")
        else:
            a.record("ATENCAO", "Objetos operacionais 2027", f"objetos existentes={existing}; calendario deve ser validado")
    a.run("Isolamento de tabelas", audit_2027_destinations)

    # Nao reprovar dados historicos apenas porque uma view operacional de 2026
    # tenha ficado defasada apos o fechamento da temporada. Sinalizar o risco.
    def audit_staleness():
        r = single(f"""
          SELECT
            (SELECT COUNT(*) FROM `{table_id('fact_projection_matches')}`
             WHERE season=2026) AS saved_future_rows,
            (SELECT COUNTIF(status!='FINISHED')*2
             FROM `{table_id('raw_matches')}` WHERE season=2026) AS expected_future_rows
        """)
        if r.saved_future_rows != r.expected_future_rows:
            a.record("ATENCAO", "Projecoes legadas 2026 possivelmente defasadas",
                     f"materializadas={r.saved_future_rows}; RAW atual exige={r.expected_future_rows}. Nao reconstruir 2026 automaticamente")
        else:
            a.record("OK", "Projecoes 2026 vs RAW", f"linhas={r.saved_future_rows}")
    a.run("Consistencia operacional legada", audit_staleness)

    print("\n=== RESULTADO DA AUDITORIA ===")
    print(f"OK={a.ok} | FALHAS={a.fail} | ATENCOES={a.warn} | PENDENTES={a.pending}")
    if a.fail:
        print("[REPROVADO] Existem falhas tecnicas. Nenhuma escrita foi realizada.")
        return 1
    print("[OK] Checagens executadas sem erros bloqueantes.")
    if a.pending or a.warn:
        print("[NAO HOMOLOGADO PARA PRD] Restam pendencias e/ou riscos explicitados acima.")
    else:
        print("[ATENCAO] Este checklist nao substitui homologacao operacional, calendario 2027 e validacao do Looker.")
    print("[READ ONLY] Somente SELECT e metadados consultados em HML.")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as error:
        print(f"[FATAL/BLOQUEADO] {type(error).__name__}: {error}", file=sys.stderr)
        sys.exit(2)
