"""Prior historico dinamico dos clubes promovidos na Serie A.

Apenas HML. Um resultado por temporada de referencia, em tabela fisica
sufixada pelo ano (ex.: agg_promoted_prior_2027).

Regra estatistica: SUM(points_on_field) / SUM(games) para campanhas de
clubes que nao disputaram a temporada imediatamente anterior.
Nao conecta 2019 com 2023 e nao utiliza a temporada projetada.
"""
from __future__ import annotations

import re

from brasileirao_bi.bq.client import table_id
from brasileirao_bi.config.environment import require_hml, require_open_season_write
from brasileirao_bi.config.seasons import CURRENT_SEASON, operational_table_name


_NAME_RE = re.compile(r'^[A-Za-z_][A-Za-z0-9_]*$')


def create_agg_promoted_prior(client, season: int | None = None,
                              target_table: str | None = None) -> dict:
    """Reconstrói o prior anterior a ``season`` e devolve a linha de QA.

    O processo exige um snapshot de identidade previamente criado. Para
    backtesting: season=2026; para a projecao: season=2027.
    """
    require_hml()
    year = int(CURRENT_SEASON if season is None else season)
    if year < 2005 or year > 2100:
        raise ValueError(f'Temporada de referencia invalida: {year}')

    target = target_table or operational_table_name('agg_promoted_prior', season=year)
    if not target.startswith('qa_'):
        require_open_season_write(year, f'PRIOR {target}')
    if not _NAME_RE.fullmatch(target):
        raise ValueError(f'Nome de tabela invalido: {target!r}')

    history = table_id('raw_historical_standings')
    raw_matches = table_id('raw_matches')
    identities = table_id('map_club_identity')
    clubs = table_id('dim_clubs')
    dest = table_id(target)

    sql = f"""
    -- Verificar conflitos antes de reescrever a tabela final.
    ASSERT NOT EXISTS (
      SELECT 1 FROM `{identities}`
      GROUP BY source_system, source_identifier
      HAVING COUNT(*) > 1
    ) AS 'Mapeamento ambiguo: chave de origem duplicada';

    ASSERT NOT EXISTS (
      SELECT 1 FROM `{clubs}` GROUP BY club_id HAVING COUNT(*) > 1
    ) AS 'dim_clubs contem club_id duplicado';

    ASSERT NOT EXISTS (
      SELECT 1 FROM `{identities}` m
      LEFT JOIN `{clubs}` d ON d.club_id = m.club_id
      WHERE d.club_id IS NULL
    ) AS 'Mapeamento aponta para club_id inexistente';

    CREATE TEMP TABLE stg_complete_api_seasons AS
    SELECT season
    FROM `{raw_matches}`
    WHERE season BETWEEN 2023 AND {year - 1}
    GROUP BY season
    HAVING COUNT(*) = 380
       AND COUNT(DISTINCT match_id) = 380
       AND COUNTIF(
         status = 'FINISHED'
         AND goals_home IS NOT NULL
         AND goals_away IS NOT NULL
       ) = 380
       AND COUNT(DISTINCT home_team_id) = 20
       AND COUNT(DISTINCT away_team_id) = 20;

    ASSERT (
      {year} <= 2023 OR EXISTS (
        SELECT 1 FROM stg_complete_api_seasons WHERE season = {year - 1}
      )
    ) AS 'Temporada imediatamente anterior nao esta completa na API';

    ASSERT NOT EXISTS (
      SELECT 1
      FROM `{history}` h
      LEFT JOIN `{identities}` m
        ON m.source_system = 'historical_csv'
       AND m.source_identifier = REGEXP_REPLACE(
         NORMALIZE_AND_CASEFOLD(TRIM(h.team_name), NFD),
         r'\\p{{M}}', ''
       )
      WHERE h.season BETWEEN 2003 AND LEAST(2019, {year - 1})
        AND (m.club_id IS NULL OR h.games IS NULL OR h.games <= 0
             OR h.points_on_field IS NULL)
    ) AS 'CSV historico: mapeamento ausente ou campanha invalida';

    ASSERT NOT EXISTS (
      SELECT 1
      FROM `{raw_matches}` r
      JOIN stg_complete_api_seasons cs USING (season)
      LEFT JOIN `{identities}` hm
        ON hm.source_system = 'football_data'
       AND hm.source_identifier = CAST(r.home_team_id AS STRING)
      LEFT JOIN `{identities}` am
        ON am.source_system = 'football_data'
       AND am.source_identifier = CAST(r.away_team_id AS STRING)
      WHERE hm.club_id IS NULL OR am.club_id IS NULL
    ) AS 'Temporada completa da API com clube nao mapeado';

    CREATE TEMP TABLE stg_standings AS
    WITH csv_standings AS (
      SELECT h.season, m.club_id, h.games, h.points_on_field
      FROM `{history}` h
      JOIN `{identities}` m
        ON m.source_system = 'historical_csv'
       AND m.source_identifier = REGEXP_REPLACE(
         NORMALIZE_AND_CASEFOLD(TRIM(h.team_name), NFD),
         r'\\p{{M}}', ''
       )
      WHERE h.season BETWEEN 2003 AND LEAST(2019, {year - 1})
    ),
    api_team_matches AS (
      SELECT r.season, hm.club_id,
        CASE WHEN r.goals_home > r.goals_away THEN 3
             WHEN r.goals_home = r.goals_away THEN 1 ELSE 0 END AS points
      FROM `{raw_matches}` r
      JOIN stg_complete_api_seasons cs USING (season)
      JOIN `{identities}` hm
        ON hm.source_system = 'football_data'
       AND hm.source_identifier = CAST(r.home_team_id AS STRING)

      UNION ALL

      SELECT r.season, am.club_id,
        CASE WHEN r.goals_away > r.goals_home THEN 3
             WHEN r.goals_away = r.goals_home THEN 1 ELSE 0 END AS points
      FROM `{raw_matches}` r
      JOIN stg_complete_api_seasons cs USING (season)
      JOIN `{identities}` am
        ON am.source_system = 'football_data'
       AND am.source_identifier = CAST(r.away_team_id AS STRING)
    ),
    api_standings AS (
      SELECT season, club_id, COUNT(*) AS games,
             SUM(points) AS points_on_field
      FROM api_team_matches
      GROUP BY season, club_id
    )
    SELECT * FROM csv_standings
    UNION ALL
    SELECT * FROM api_standings;

    ASSERT NOT EXISTS (
      SELECT 1 FROM stg_standings
      GROUP BY season, club_id HAVING COUNT(*) > 1
    ) AS 'Duas campanhas para o mesmo clube e temporada';

    ASSERT NOT EXISTS (
      SELECT 1 FROM stg_standings
      GROUP BY season
      HAVING COUNT(*) != CASE
        WHEN season IN (2003, 2004) THEN 24
        WHEN season = 2005 THEN 22
        ELSE 20 END
    ) AS 'Temporada incompleta ou com duplicidade de clubes';

    CREATE TEMP TABLE stg_promoted AS
    SELECT s.season, s.club_id, s.games, s.points_on_field
    FROM stg_standings s
    JOIN (SELECT DISTINCT season FROM stg_standings) previous_year
      ON previous_year.season = s.season - 1
    LEFT JOIN stg_standings previous_club
      ON previous_club.season = s.season - 1
     AND previous_club.club_id = s.club_id
    WHERE previous_club.club_id IS NULL;

    ASSERT (SELECT COUNT(*) > 0 FROM stg_promoted)
       AS 'Nenhuma campanha promovida para calcular o prior';

    CREATE OR REPLACE TABLE `{dest}` AS
    SELECT
      {year} AS reference_season,
      COUNT(DISTINCT season) AS seasons_used,
      COUNT(*) AS promoted_club_seasons,
      SUM(points_on_field) AS points_on_field,
      SUM(games) AS games,
      SAFE_DIVIDE(SUM(points_on_field), SUM(games)) AS prior_ppj,
      38.0 * SAFE_DIVIDE(SUM(points_on_field), SUM(games)) AS prior_points_38,
      CURRENT_TIMESTAMP() AS calculated_at
    FROM stg_promoted;
    """
    client.query(sql).result()
    rows = list(client.query(f'SELECT * FROM `{dest}`').result())
    if len(rows) != 1:
        raise RuntimeError(f'Esperado um registro em {target}; encontrados {len(rows)}')
    row = dict(rows[0].items())
    if row['reference_season'] != year or row['prior_ppj'] is None:
        raise RuntimeError(f'Prior invalido para {year}: {row}')
    return row
