"""Backtesting A/B do prior em 2026: pre-temporada e rodada 30.

Use na raiz do repositorio: python scripts/run_prior_checkpoints_qa.py
Todos os objetos gerados iniciam com qa_ e requerem HML.
O grupo de controle suprime SOMENTE a chamada aditiva ao prior
via unittest.mock.patch, sem modificar future.py ou os dados originais.
"""

from __future__ import annotations

from contextlib import contextmanager
from unittest.mock import patch

from brasileirao_bi.bq.client import get_bq_client, table_id
from brasileirao_bi.config.environment import require_hml
from brasileirao_bi.config.seasons import CURRENT_SEASON
from brasileirao_bi.etl.transforms import promoted_prior_integration
from brasileirao_bi.etl.transforms.form import create_agg_form_current
from brasileirao_bi.etl.transforms.future import create_dim_future_matches_enriched
from brasileirao_bi.etl.transforms.mart import (
    create_matches_enriched,
    create_fact_matches_running,
)
from brasileirao_bi.etl.transforms.projection import (
    create_fact_projection_matches,
    create_fact_projection_micro,
)

YEAR = 2026
SCENARIOS = (
    ("preseason", "qa_matches_2026_preseason", 380),
    ("round30", "qa_matches_2026_round30", 80),
)
FINAL = "agg_team_season_hist_2026"


def one(client, sql: str) -> dict:
    rows = list(client.query(sql).result())
    if len(rows) != 1:
        raise RuntimeError(f"Esperada uma linha; retornaram {len(rows)}")
    return dict(rows[0].items())


def table(client, name: str) -> None:
    client.get_table(table_id(name))


def run_scenario(client, label: str, source: str, remaining_matches: int) -> None:
    prefix = f"qa_{label}"
    enriched = f"{prefix}_matches_enriched"
    running = f"{prefix}_fact_matches_running"
    form = f"{prefix}_agg_form"
    old_future = f"{prefix}_future_control_alpha0"
    new_future = f"{prefix}_future_prior_alpha0"
    old_projection = f"{prefix}_projection_control_alpha0"
    new_projection = f"{prefix}_projection_prior_alpha0"
    old_micro = f"{prefix}_micro_control_alpha0"
    new_micro = f"{prefix}_micro_prior_alpha0"

    print(f"\n=== {label.upper()} ===", flush=True)
    table(client, source)
    check_source = one(
        client,
        f"""
      SELECT COUNT(*) AS total,
             COUNTIF(status='FINISHED') AS finished,
             COUNTIF(status!='FINISHED') AS remaining
      FROM `{table_id(source)}` WHERE season={YEAR}
    """,
    )
    print("Snapshot:", check_source, flush=True)
    assert check_source["total"] == 380, "Snapshot com total diferente de 380"
    assert (
        check_source["remaining"] == remaining_matches
    ), "Partidas futuras inesperadas"

    create_matches_enriched(client, source_table=source, target_table=enriched)
    create_fact_matches_running(client, source_table=enriched, target_table=running)
    create_agg_form_current(
        client, source_table=running, target_table=form, season=YEAR
    )

    # Controle: executa o SQL historico do future.py, suprimindo somente
    # a etapa aditiva de prior. A alteracao e em memoria e apenas nesta chamada.
    with patch.object(
        promoted_prior_integration, "apply_dynamic_promoted_prior", return_value={}
    ):
        create_dim_future_matches_enriched(
            client,
            source_matches=running,
            source_form=form,
            target_table=old_future,
        )

    # Novo: mesmo SQL e mesmos dados, mas com prior historico habilitado.
    create_dim_future_matches_enriched(
        client,
        source_matches=running,
        source_form=form,
        target_table=new_future,
    )

    isolation = one(
        client,
        f"""
      WITH compare AS (
        SELECT n.match_id, n.team_id, n.team_name,
          n.origem_ppj AS origem_nova,
          n.ppj_final_previsao AS novo,
          o.ppj_final_previsao AS antigo
        FROM `{table_id(new_future)}` n
        JOIN `{table_id(old_future)}` o
          ON n.match_id=o.match_id AND n.team_id=o.team_id AND n.season=o.season
        WHERE n.season={YEAR}
      )
      SELECT COUNT(*) AS compared_rows,
        COUNTIF(origem_nova IN ('PRIOR_PROMOVIDO_HISTORICO',
                               'PRIOR_PROMOVIDO_MAIS_FORMA')) AS rows_prior,
        COUNTIF(origem_nova NOT IN ('PRIOR_PROMOVIDO_HISTORICO',
                                   'PRIOR_PROMOVIDO_MAIS_FORMA')
          AND (novo IS DISTINCT FROM antigo)) AS changed_other_rows,
        STRING_AGG(DISTINCT IF(origem_nova IN (
          'PRIOR_PROMOVIDO_HISTORICO', 'PRIOR_PROMOVIDO_MAIS_FORMA'),
          team_name, NULL), ', ') AS teams_prior
      FROM compare
    """,
    )
    print("Isolamento:", isolation, flush=True)
    expected = remaining_matches * 2
    if isolation["compared_rows"] != expected or isolation["changed_other_rows"] != 0:
        raise RuntimeError("Inconsistencia no controle A/B ou alteracao fora do prior")
    expected_prior_rows = 2 * (remaining_matches * 2 // 20)

    if isolation["rows_prior"] != expected_prior_rows:
        raise RuntimeError(
            f"Linhas com prior: {isolation['rows_prior']}; "
            f"esperadas: {expected_prior_rows}"
        )

    for future, projection, micro in (
        (old_future, old_projection, old_micro),
        (new_future, new_projection, new_micro),
    ):
        create_fact_projection_matches(
            client,
            alpha_difficulty=0.0,
            source_table=future,
            target_table=projection,
        )
        create_fact_projection_micro(
            client,
            source_running=running,
            source_projection=projection,
            target_table=micro,
        )

    metrics = one(
        client,
        f"""
      WITH comp AS (
        SELECT n.team_id, n.team_name,
          n.projected_points_total_adj AS com_prior,
          b.projected_points_total_adj AS controle,
          a.points AS real,
          -- ritmo atual bruto, apenas quando ha jogos efetivamente realizados
          SAFE_DIVIDE(b.points_so_far, b.games_played) * 38 AS ritmo
        FROM `{table_id(new_micro)}` n
        JOIN `{table_id(old_micro)}` b
          ON n.team_id=b.team_id AND n.season=b.season
        JOIN `{table_id(FINAL)}` a ON a.team_id=n.team_id
        WHERE n.season={YEAR}
      )
      SELECT COUNT(*) AS clubs,
         ROUND(AVG(ABS(controle-real)),3) AS mae_control,
         ROUND(AVG(ABS(com_prior-real)),3) AS mae_prior,
         ROUND(SQRT(AVG(POW(controle-real,2))),3) AS rmse_control,
         ROUND(SQRT(AVG(POW(com_prior-real,2))),3) AS rmse_prior,
         ROUND(AVG(com_prior-real),3) AS bias_prior,
         ROUND(AVG(ABS(ritmo-real)),3) AS mae_pace_when_available
      FROM comp
    """,
    )
    print("Metricas:", metrics, flush=True)
    if metrics["clubs"] != 20:
        raise RuntimeError("O backtest precisa avaliar os 20 clubes")

    detail_sql = f"""
    WITH affected AS (
      SELECT DISTINCT team_id, team_name
      FROM `{table_id(new_future)}`
      WHERE origem_ppj IN ('PRIOR_PROMOVIDO_HISTORICO', 'PRIOR_PROMOVIDO_MAIS_FORMA')
    )
    SELECT a.team_name,
      ROUND(o.projected_points_total_adj,2) AS controle,
      ROUND(n.projected_points_total_adj,2) AS com_prior,
      f.points AS real
    FROM affected a
    JOIN `{table_id(new_micro)}` n ON a.team_id=n.team_id AND n.season={YEAR}
    JOIN `{table_id(old_micro)}` o ON a.team_id=o.team_id AND o.season={YEAR}
    JOIN `{table_id(FINAL)}` f ON a.team_id=f.team_id
    ORDER BY a.team_name
    """
    for row in client.query(detail_sql).result():
        print("Clube afetado:", dict(row.items()), flush=True)


def main() -> None:
    require_hml()
    if int(CURRENT_SEASON) != YEAR:
        raise RuntimeError(
            f"Backtesting configurado para {YEAR}, mas CURRENT_SEASON={CURRENT_SEASON}. "
            "Ajuste apenas o ambiente HML de QA; nao altere PRD."
        )
    client = get_bq_client()
    for name in (
        "raw_matches",
        "raw_teams",
        "dim_teams_latest",
        "map_club_identity",
        "agg_promoted_prior_2026",
        FINAL,
    ):
        table(client, name)
    for name, source, remaining_matches in SCENARIOS:
        run_scenario(client, name, source, remaining_matches)


if __name__ == "__main__":
    main()
