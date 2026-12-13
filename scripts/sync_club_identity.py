"""Reproduz snapshots de identidade em HML, sem trocar club_id existentes.

Uso: python scripts/sync_club_identity.py
Requer data/reference/dim_clubs.csv e map_club_identity.csv versionados.
Nao modifica PRD; rejeita conflitos entre o snapshot e o destino.
"""
from __future__ import annotations

import csv
import json
from pathlib import Path

from google.cloud import bigquery

from brasileirao_bi.bq.client import get_bq_client, table_id
from brasileirao_bi.config.environment import require_hml

ROOT = Path(__file__).resolve().parents[1]


def read_csv(name: str) -> list[dict[str, str]]:
    path = ROOT / 'data' / 'reference' / name
    with path.open('r', encoding='utf-8-sig', newline='') as f:
        return list(csv.DictReader(f))


def main() -> None:
    require_hml()
    clubs = read_csv('dim_clubs.csv')
    maps = read_csv('map_club_identity.csv')
    if not clubs or not maps:
        raise RuntimeError('Snapshots de identidade vazios')

    dim = table_id('dim_clubs')
    mapping = table_id('map_club_identity')
    sql = f"""
    CREATE TEMP TABLE desired_clubs AS
    SELECT
      JSON_VALUE(entry, '$.club_id') AS club_id,
      JSON_VALUE(entry, '$.canonical_key') AS canonical_key,
      JSON_VALUE(entry, '$.canonical_name') AS canonical_name
    FROM UNNEST(JSON_QUERY_ARRAY(@clubs_json)) AS entry;

    CREATE TEMP TABLE desired_mapping AS
    SELECT
      JSON_VALUE(entry, '$.source_system') AS source_system,
      JSON_VALUE(entry, '$.source_identifier') AS source_identifier,
      JSON_VALUE(entry, '$.source_team_name') AS source_team_name,
      JSON_VALUE(entry, '$.club_id') AS club_id,
      JSON_VALUE(entry, '$.mapping_method') AS mapping_method
    FROM UNNEST(JSON_QUERY_ARRAY(@maps_json)) AS entry;

    ASSERT NOT EXISTS (
      SELECT 1 FROM desired_clubs GROUP BY club_id HAVING COUNT(*) > 1
    ) AS 'Snapshot com club_id duplicado';
    ASSERT NOT EXISTS (
      SELECT 1 FROM desired_clubs GROUP BY canonical_key HAVING COUNT(*) > 1
    ) AS 'Snapshot com chave canonica duplicada';
    ASSERT NOT EXISTS (
      SELECT 1 FROM desired_mapping
      GROUP BY source_system, source_identifier HAVING COUNT(*) > 1
    ) AS 'Snapshot com origem duplicada';
    ASSERT NOT EXISTS (
      SELECT 1 FROM desired_mapping m
      LEFT JOIN desired_clubs c ON c.club_id = m.club_id
      WHERE c.club_id IS NULL
    ) AS 'Snapshot tem mapeamento para club_id desconhecido';
    ASSERT NOT EXISTS (
      SELECT 1 FROM desired_clubs s
      JOIN `{dim}` t ON t.canonical_key = s.canonical_key
      WHERE t.club_id != s.club_id
    ) AS 'CONFLITO: canonical_key ja possui outro club_id';
    ASSERT NOT EXISTS (
      SELECT 1 FROM desired_clubs s
      JOIN `{dim}` t ON t.club_id = s.club_id
      WHERE t.canonical_key != s.canonical_key
    ) AS 'CONFLITO: club_id ja identifica outra chave';
    ASSERT NOT EXISTS (
      SELECT 1 FROM desired_mapping s
      JOIN `{mapping}` t
        ON t.source_system = s.source_system
       AND t.source_identifier = s.source_identifier
      WHERE t.club_id != s.club_id
    ) AS 'CONFLITO: ID da fonte ja associado a outro clube';

    BEGIN TRANSACTION;

    MERGE `{dim}` t
    USING desired_clubs s ON t.club_id = s.club_id
    WHEN NOT MATCHED THEN
      INSERT (club_id, canonical_key, canonical_name, created_at)
      VALUES (s.club_id, s.canonical_key, s.canonical_name, CURRENT_TIMESTAMP());

    MERGE `{mapping}` t
    USING desired_mapping s
      ON t.source_system = s.source_system
     AND t.source_identifier = s.source_identifier
    WHEN NOT MATCHED THEN
      INSERT (source_system, source_identifier, source_team_name,
              club_id, mapping_method, updated_at)
      VALUES (s.source_system, s.source_identifier, s.source_team_name,
              s.club_id, s.mapping_method, CURRENT_TIMESTAMP());

    COMMIT TRANSACTION;
    """
    job_config = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter('clubs_json', 'STRING',
                                    json.dumps(clubs, ensure_ascii=False)),
        bigquery.ScalarQueryParameter('maps_json', 'STRING',
                                    json.dumps(maps, ensure_ascii=False)),
    ])
    get_bq_client().query(sql, job_config=job_config).result()
    print(f'Identidades sincronizadas em HML: {len(clubs)} clubes, '
          f'{len(maps)} mapeamentos. IDs existentes preservados.')


if __name__ == '__main__':
    main()
