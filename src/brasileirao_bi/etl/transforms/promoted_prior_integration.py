"""Prior historico para clubes promovidos sem historico individual.

Camada aditiva do future.py (HML): ajusta somente os clubes identificados
como promovidos na temporada de referencia, com historico direto E geral
indisponiveis. Nao reescreve o modelo para os demais clubes.
"""
from __future__ import annotations

import math
import re

from google.cloud import bigquery

from brasileirao_bi.bq.client import table_id
from brasileirao_bi.config.environment import require_hml, require_open_season_write
from brasileirao_bi.config.seasons import CURRENT_SEASON, operational_table_name

_TABLE_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def apply_dynamic_promoted_prior(
    client,
    *,
    source_running: str,
    target_table: str,
    season: int | None = None,
    prior_strength_games: float = 10.0,
) -> dict:
    """Ajusta a tabela futura apos o SQL existente de future.py.

    - Le prior por ano (previamente calculado de anos anteriores).
    - Reconhece promovidos por club_id, comparando a API do ano anterior.
    - Aplica shrinkage de forma observada com prior historico somente se
      nao ha historico individual local/visitante nem contra adversario.
    - O k=10 e HIPERPARAMETRO experimental, a validar no backtesting.
    """
    require_hml()
    year = int(CURRENT_SEASON if season is None else season)
    if year < 2024 or year > 2100:
        raise ValueError("Este ajuste exige uma temporada anterior com API (>= 2024)")
    if not math.isfinite(prior_strength_games) or prior_strength_games <= 0:
        raise ValueError("prior_strength_games deve ser positivo e finito")
    if not target_table or not source_running:
        raise ValueError("As tabelas de origem e destino sao obrigatorias")
    for name in (source_running, target_table):
        if not _TABLE_RE.fullmatch(name):
            raise ValueError(f"Nome de tabela invalido: {name}")
    if source_running.startswith("qa_") != target_table.startswith("qa_"):
        raise ValueError("Execucao QA exige origem e destino qa_")
    if not target_table.startswith("qa_"):
        require_open_season_write(year, f"PRIOR UPDATE {target_table}")

    raw = table_id("raw_matches")
    identity = table_id("map_club_identity")
    prior = table_id(operational_table_name("agg_promoted_prior", season=year))
    running = table_id(source_running)
    target = table_id(target_table)

    sql = f"""
    ASSERT (
      SELECT COUNT(*) = 1
         AND MIN(reference_season) = {year}
         AND MIN(prior_ppj) > 0
         AND MAX(prior_ppj) <= 3
      FROM `{prior}`
    ) AS 'Prior ausente ou invalido para temporada';

    ASSERT (
      SELECT COUNT(*) = 380
         AND COUNT(DISTINCT match_id) = 380
         AND COUNTIF(status = 'FINISHED'
             AND goals_home IS NOT NULL AND goals_away IS NOT NULL) = 380
      FROM `{raw}`
      WHERE season = {year - 1}
    ) AS 'Temporada anterior incompleta: nao e possivel detectar promovidos';

    ASSERT NOT EXISTS (
      SELECT 1 FROM `{identity}`
      WHERE source_system = 'football_data'
      GROUP BY source_identifier
      HAVING COUNT(*) > 1
    ) AS 'IDs externos de clubes duplicados';

    ASSERT NOT EXISTS (
      SELECT 1
      FROM (SELECT DISTINCT team_id FROM `{running}` WHERE season = {year}) t
      LEFT JOIN `{identity}` m ON m.source_system = 'football_data'
        AND m.source_identifier = CAST(t.team_id AS STRING)
      WHERE m.club_id IS NULL
    ) AS 'Ha clube atual sem identidade canonica';

    CREATE TEMP TABLE stg_promoted_prior AS
    WITH previous_api_teams AS (
      SELECT home_team_id AS team_id
      FROM `{raw}` WHERE season = {year - 1}
      UNION DISTINCT
      SELECT away_team_id AS team_id
      FROM `{raw}` WHERE season = {year - 1}
    ),
    previous_clubs AS (
      SELECT DISTINCT m.club_id
      FROM previous_api_teams t
      JOIN `{identity}` m
        ON m.source_system = 'football_data'
       AND m.source_identifier = CAST(t.team_id AS STRING)
    ),
    current_teams AS (
      SELECT
        r.team_id,
        m.club_id,
        COUNT(DISTINCT IF(r.status = 'FINISHED', r.match_id, NULL))
          AS jogos_observados
      FROM `{running}` r
      JOIN `{identity}` m
        ON m.source_system = 'football_data'
       AND m.source_identifier = CAST(r.team_id AS STRING)
      WHERE r.season = {year}
      GROUP BY r.team_id, m.club_id
    )
    SELECT
      c.team_id,
      c.jogos_observados,
      p.prior_ppj
    FROM current_teams c
    CROSS JOIN `{prior}` p
    LEFT JOIN previous_clubs b ON b.club_id = c.club_id
    WHERE b.club_id IS NULL;

    ASSERT NOT EXISTS (
      SELECT 1 FROM stg_promoted_prior GROUP BY team_id HAVING COUNT(*) > 1
    ) AS 'Clube promovido duplicado na etapa de ajuste';

    ASSERT NOT EXISTS (
      SELECT 1
      FROM `{target}` d
      JOIN stg_promoted_prior s ON d.team_id = s.team_id
      WHERE d.season = {year}
        AND d.ppj_hist_adv_local IS NULL
        AND d.ppj_hist_fallback_local IS NULL
        AND (d.ppj_forma_atual < 0 OR d.ppj_forma_atual > 3)
    ) AS 'PPJ de forma invalido para shrinkage';

    UPDATE `{target}` d
    SET
      ppj_hist_base = s.prior_ppj,
      ppj_final_previsao = CASE
        WHEN d.ppj_forma_atual IS NULL THEN s.prior_ppj
        ELSE SAFE_DIVIDE(
          s.prior_ppj * @k + d.ppj_forma_atual * s.jogos_observados,
          @k + s.jogos_observados
        )
      END,
      origem_ppj = CASE
        WHEN d.ppj_forma_atual IS NULL THEN 'PRIOR_PROMOVIDO_HISTORICO'
        ELSE 'PRIOR_PROMOVIDO_MAIS_FORMA'
      END
    FROM stg_promoted_prior s
    WHERE d.season = {year}
      AND d.team_id = s.team_id
      AND d.ppj_hist_adv_local IS NULL
      AND d.ppj_hist_fallback_local IS NULL;

    -- O PPJ foi atualizado no UPDATE acima. Agora sincronizamos o campo
    -- derivado, preservando exatamente os limiares existentes de future.py.
    -- BigQuery avalia este UPDATE como um statement posterior ao primeiro.
    UPDATE `{target}` d
    SET resultado_esperado_matchup = CASE
      WHEN d.ppj_final_previsao >= CASE
        WHEN d.categoria_matchup = 'Freguês' THEN 1.8
        WHEN d.categoria_matchup = 'Neutro' THEN 2.0
        WHEN d.categoria_matchup = 'Carrasco' THEN 2.2
        ELSE 2.0
      END THEN 'Vitória'
      WHEN d.ppj_final_previsao >= 1.2 THEN 'Empate'
      ELSE 'Derrota'
    END
    FROM stg_promoted_prior s
    WHERE d.season = {year}
      AND d.team_id = s.team_id
      AND d.ppj_hist_adv_local IS NULL
      AND d.ppj_hist_fallback_local IS NULL;

    -- Regression guard: nenhuma linha alcançada pelo prior pode conservar
    -- um rótulo que contradiga o PPJ efetivamente salvo.
    ASSERT NOT EXISTS (
      SELECT 1
      FROM `{target}` d
      JOIN stg_promoted_prior s ON s.team_id = d.team_id
      WHERE d.season = {year}
        AND d.ppj_hist_adv_local IS NULL
        AND d.ppj_hist_fallback_local IS NULL
        AND d.resultado_esperado_matchup IS DISTINCT FROM CASE
          WHEN d.ppj_final_previsao >= CASE
            WHEN d.categoria_matchup = 'Freguês' THEN 1.8
            WHEN d.categoria_matchup = 'Neutro' THEN 2.0
            WHEN d.categoria_matchup = 'Carrasco' THEN 2.2
            ELSE 2.0
          END THEN 'Vitória'
          WHEN d.ppj_final_previsao >= 1.2 THEN 'Empate'
          ELSE 'Derrota'
        END
    ) AS 'Resultado esperado divergente do PPJ depois do prior';

    SELECT
      COUNT(*) AS rows_with_prior,
      COUNT(DISTINCT team_id) AS teams_with_prior,
      ARRAY_AGG(DISTINCT team_name IGNORE NULLS ORDER BY team_name)
        AS team_names
    FROM `{target}`
    WHERE season = {year}
      AND origem_ppj IN (
        'PRIOR_PROMOVIDO_HISTORICO', 'PRIOR_PROMOVIDO_MAIS_FORMA'
      );
    """
    job_config = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("k", "FLOAT64", float(prior_strength_games))
    ])
    rows = list(client.query(sql, job_config=job_config).result())
    if len(rows) != 1:
        raise RuntimeError("Consulta de auditoria nao retornou uma linha")
    return dict(rows[0].items())
