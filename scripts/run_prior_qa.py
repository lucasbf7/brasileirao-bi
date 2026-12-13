"""Backtesting A/B na rodada 19 de 2026, somente HML.

Compara o modelo anterior sem modificador extra de dificuldade (alpha=0)
com o modelo identico, adicionando prior historico aos promovidos sem hist.
"""
from __future__ import annotations

from brasileirao_bi.bq.client import get_bq_client, table_id
from brasileirao_bi.config.environment import require_hml
from brasileirao_bi.etl.transforms.future import create_dim_future_matches_enriched
from brasileirao_bi.etl.transforms.projection import (
    create_fact_projection_matches,
    create_fact_projection_micro,
)

YEAR = 2026
RUNNING = "qa_round19_fact_matches_running"
FORM = "qa_round19_agg_form"
FUTURE_NEW = "qa_round19_dim_future_matches_enriched_prior"
PROJECTION_NEW = "qa_round19_fact_projection_matches_prior_alpha0"
MICRO_NEW = "qa_round19_fact_projection_micro_prior_alpha0"
BASELINE_MICRO = "qa_round19_fact_projection_micro_alpha0"


def main() -> None:
    require_hml()
    c = get_bq_client()
    # Falhar antes de executar transformacoes se referencias obrigatorias ausentes.
    for name in (
        "agg_promoted_prior_2026", RUNNING, FORM,
        "qa_round19_dim_future_matches_enriched", BASELINE_MICRO,
        "agg_team_season_hist_2026",
    ):
        c.get_table(table_id(name))

    create_dim_future_matches_enriched(
        c,
        source_matches=RUNNING,
        source_form=FORM,
        target_table=FUTURE_NEW,
    )
    audit = f"""
    SELECT
      COUNT(*) AS rows_future,
      COUNT(DISTINCT team_id) AS teams_future,
      COUNTIF(ppj_final_previsao IS NULL) AS null_ppj,
      COUNTIF(origem_ppj IN (
        'PRIOR_PROMOVIDO_HISTORICO',
        'PRIOR_PROMOVIDO_MAIS_FORMA'
      )) AS adjusted_rows,
      STRING_AGG(DISTINCT IF(origem_ppj IN (
        'PRIOR_PROMOVIDO_HISTORICO',
        'PRIOR_PROMOVIDO_MAIS_FORMA'
      ), team_name, NULL), ', ') AS adjusted_clubs
    FROM `{table_id(FUTURE_NEW)}`
    WHERE season = {YEAR}
    """
    check = dict(next(iter(c.query(audit).result())).items())
    print("QA future:", check)
    if (check["rows_future"] != 380 or check["teams_future"] != 20
            or check["null_ppj"] != 0 or check["adjusted_rows"] != 38):
        raise RuntimeError("QA nao corresponde a 380 linhas / 20 times / 38 linhas ajustadas")

    structural = f"""
    SELECT
      COUNT(*) AS compared_rows,
      COUNTIF(n.origem_ppj NOT IN (
        'PRIOR_PROMOVIDO_HISTORICO', 'PRIOR_PROMOVIDO_MAIS_FORMA'
      ) AND ABS(n.ppj_final_previsao - o.ppj_final_previsao) > 1e-8)
        AS changed_outside_prior,
      COUNTIF(n.origem_ppj IN (
        'PRIOR_PROMOVIDO_HISTORICO', 'PRIOR_PROMOVIDO_MAIS_FORMA'
      )) AS rows_with_prior
    FROM `{table_id(FUTURE_NEW)}` n
    JOIN `{table_id('qa_round19_dim_future_matches_enriched')}` o
      ON n.match_id = o.match_id AND n.team_id = o.team_id
    WHERE n.season = {YEAR} AND o.season = {YEAR}
    """
    consistency = dict(next(iter(c.query(structural).result())).items())
    print("Isolamento da alteracao:", consistency)
    if (consistency["compared_rows"] != 380 or
        consistency["changed_outside_prior"] != 0 or
        consistency["rows_with_prior"] != 38):
        raise RuntimeError("Mudancas inesperadas fora dos promovidos: revise o SQL anterior")

    create_fact_projection_matches(
        c, alpha_difficulty=0.0,
        source_table=FUTURE_NEW, target_table=PROJECTION_NEW,
    )
    create_fact_projection_micro(
        c, source_running=RUNNING, source_projection=PROJECTION_NEW,
        target_table=MICRO_NEW,
    )

    metrics = f"""
    WITH compara AS (
      SELECT p.team_id,
             p.projected_points_total_adj AS novo,
             b.projected_points_total_adj AS anterior,
             a.points AS real
      FROM `{table_id(MICRO_NEW)}` p
      JOIN `{table_id(BASELINE_MICRO)}` b
        ON b.team_id = p.team_id AND b.season = p.season
      JOIN `{table_id('agg_team_season_hist_2026')}` a
        ON a.team_id = p.team_id
      WHERE p.season = {YEAR}
    )
    SELECT COUNT(*) AS clubes,
      ROUND(AVG(ABS(anterior-real)), 3) AS mae_anterior,
      ROUND(AVG(ABS(novo-real)), 3) AS mae_prior,
      ROUND(SQRT(AVG(POW(anterior-real,2))), 3) AS rmse_anterior,
      ROUND(SQRT(AVG(POW(novo-real,2))), 3) AS rmse_prior,
      ROUND(AVG(novo-real), 3) AS vies_prior,
      ROUND(AVG(novo-anterior), 3) AS efeito_medio_prior
    FROM compara
    """
    result = dict(next(iter(c.query(metrics).result())).items())
    print("Comparacao rodada 19:", result)
    if result["clubes"] != 20:
        raise RuntimeError("Backtesting com menos de 20 clubes")

    detail = f"""
    WITH affected AS (
      SELECT DISTINCT team_id, team_name
      FROM `{table_id(FUTURE_NEW)}`
      WHERE origem_ppj IN ('PRIOR_PROMOVIDO_HISTORICO',
                           'PRIOR_PROMOVIDO_MAIS_FORMA')
    )
    SELECT x.team_name,
      ROUND(b.projected_points_total_adj, 2) AS anterior,
      ROUND(p.projected_points_total_adj, 2) AS com_prior,
      ROUND(a.points, 2) AS final_real
    FROM affected x
    JOIN `{table_id(MICRO_NEW)}` p ON p.team_id = x.team_id
    JOIN `{table_id(BASELINE_MICRO)}` b
      ON b.team_id = x.team_id AND b.season = p.season
    JOIN `{table_id('agg_team_season_hist_2026')}` a ON a.team_id = x.team_id
    WHERE p.season = {YEAR}
    ORDER BY x.team_name
    """
    print("Clubes afetados:")
    for row in c.query(detail).result():
        print(dict(row.items()))


if __name__ == "__main__":
    main()
