"""Salva snapshot versionavel das identidades ja auditadas na HML.

Uso no projeto: python scripts/export_club_identity.py
NAO gera novos IDs, NAO escreve no BigQuery e NAO substitui snapshots divergentes.
"""
from __future__ import annotations

import csv
import io
from pathlib import Path

from brasileirao_bi.bq.client import get_bq_client, table_id
from brasileirao_bi.config.environment import require_hml

ROOT = Path(__file__).resolve().parents[1]
OUT_DIR = ROOT / 'data' / 'reference'

SPECS = {
    'dim_clubs': (
        ('club_id', 'canonical_key', 'canonical_name'),
        'canonical_key, club_id',
    ),
    'map_club_identity': (
        ('source_system', 'source_identifier', 'source_team_name',
         'club_id', 'mapping_method'),
        'source_system, source_identifier',
    ),
}


def render_csv(fields: tuple[str, ...], records: list[dict]) -> str:
    dest = io.StringIO(newline='')
    writer = csv.DictWriter(dest, fieldnames=fields, lineterminator='\n')
    writer.writeheader()
    writer.writerows(records)
    return dest.getvalue()


def main() -> None:
    require_hml()
    client = get_bq_client()
    datasets: dict[str, list[dict]] = {}
    files: dict[Path, str] = {}

    for table_name, (fields, ordering) in SPECS.items():
        fields_sql = ', '.join(fields)
        sql = (f'SELECT {fields_sql} FROM `{table_id(table_name)}` '
               f'ORDER BY {ordering}')
        records = [dict(row.items()) for row in client.query(sql).result()]
        if not records:
            raise RuntimeError(f'Tabela vazia: {table_name}')
        datasets[table_name] = records
        files[OUT_DIR / f'{table_name}.csv'] = render_csv(fields, records)

    clubs = datasets['dim_clubs']
    mappings = datasets['map_club_identity']
    keys = [row['canonical_key'] for row in clubs]
    ids = [row['club_id'] for row in clubs]
    source_keys = [(row['source_system'], row['source_identifier'])
                   for row in mappings]
    if len(keys) != len(set(keys)) or len(ids) != len(set(ids)):
        raise RuntimeError('dim_clubs contem IDs ou canonical_keys duplicados')
    if len(source_keys) != len(set(source_keys)):
        raise RuntimeError('map_club_identity contem chaves de origem duplicadas')
    if not {row['club_id'] for row in mappings}.issubset(set(ids)):
        raise RuntimeError('Existem mapeamentos apontando para clube inexistente')
    if any(not row['club_id'] or not row['canonical_key'] for row in clubs):
        raise RuntimeError('dim_clubs contem IDs ou chaves vazias')
    if any(not row['source_identifier'] or not row['club_id'] for row in mappings):
        raise RuntimeError('map_club_identity contem valores essenciais vazios')

    # A verificacao ocorre antes de gravar qualquer um dos dois CSVs.
    for path, content in files.items():
        if path.exists() and path.read_text(encoding='utf-8-sig') != content:
            raise RuntimeError(
                f'Snapshot existente diverge: {path}. '
                'Inspecione e versione a alteracao antes de atualiza-lo.'
            )

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    for path, content in files.items():
        if not path.exists():
            path.write_text(content, encoding='utf-8', newline='')
        print(f'{path.relative_to(ROOT)}: OK')

    csv_count = sum(row['source_system'] == 'historical_csv' for row in mappings)
    api_count = sum(row['source_system'] == 'football_data' for row in mappings)
    print(f'Identidades: {len(clubs)} | CSV: {csv_count} | API: {api_count}')
    print('Snapshot pronto para revisar e versionar. Nenhuma escrita no BQ.')


if __name__ == '__main__':
    main()
