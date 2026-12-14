"""Read-only preflight of the Brasileirão BI multiseason migration to 2027.

Usage, from repository root, after .\\scripts\\env.hml.ps1:
    python scripts/audit_2027_readiness.py

Does not write to BigQuery or to project files. Does not change CURRENT_SEASON.
"""
from __future__ import annotations

import os
import re
import sys
from pathlib import Path
from collections import defaultdict

PROJECT = "brasileirao-bi-analytics"
DATASET = "brasileirao_bi_hml"
REGION = "southamerica-east1"
TARGET_SEASON = 2027


def verify_hml() -> None:
    observed = {
        "GCP_PROJECT_ID": os.getenv("GCP_PROJECT_ID"),
        "BQ_DATASET": os.getenv("BQ_DATASET"),
        "BQ_LOCATION": os.getenv("BQ_LOCATION"),
    }
    print("\n=== AMBIENTE (READ ONLY) ===")
    for key, value in observed.items():
        print(f"{key}: {value!r}")
    expected = {"GCP_PROJECT_ID": PROJECT, "BQ_DATASET": DATASET, "BQ_LOCATION": REGION}
    if observed != expected:
        raise SystemExit("BLOQUEADO: ambiente nao corresponde ao HML esperado")


def code_audit(root: Path) -> None:
    print("\n=== REFERENCIAS A REVISAR PARA 2027 ===")
    dirs = [
        root / "src" / "brasileirao_bi",
        root / "scripts",
        root / "sql",
        root / ".github" / "workflows",
    ]
    patterns = [
        ("GUARD", re.compile(r"CURRENT_SEASON\s*(?:!=|==|<=|>=|<|>)\s*2026|2026\s*(?:!=|==|<=|>=|<|>)\s*CURRENT_SEASON")),
        ("FIXED_TABLE", re.compile(r"\b(?:cur_|agg_|fact_|dim_|monte_carlo_|raw_|vw_)[a-zA-Z0-9_]*_2026\b|\b(?:cur_|agg_|fact_|dim_)[a-zA-Z0-9_]*_23_25\b", re.I)),
        ("SEASON_FILTER", re.compile(r"\b(?:season|current_season)\s*(?:=|==|!=|<|>)\s*2026\b|\b2026\s+(?:AS\s+season|as\s+season)\b", re.I)),
        ("YEAR_LITERAL", re.compile(r"\b2026\b")),
    ]
    matches = defaultdict(list)
    for directory in dirs:
        if not directory.exists():
            continue
        for path in sorted(directory.rglob("*")):
            if not path.is_file() or path.suffix.lower() not in {".py", ".sql", ".yml", ".yaml", ".ps1"}:
                continue
            if any(p in {"__pycache__", "_prior_patch", ".venv"} for p in path.parts):
                continue
            try:
                lines = path.read_text(encoding="utf-8-sig").splitlines()
            except (OSError, UnicodeDecodeError):
                continue
            for line_number, line in enumerate(lines, 1):
                for category, pattern in patterns:
                    if pattern.search(line):
                        excerpt = line.strip()[:150]
                        matches[category].append(f"{path.relative_to(root)}:{line_number}  {excerpt}")
                        break
    for category in ["GUARD", "FIXED_TABLE", "SEASON_FILTER", "YEAR_LITERAL"]:
        items = matches[category]
        print(f"\n[{category}] {len(items)} ocorrencias (candidatas; algumas sao historicas legitimas)")
        for item in items[:35]:
            print("  ", item)
        if len(items) > 35:
            print(f"  ... e mais {len(items) - 35} ocorrencias")

    print("\n=== ARQUIVOS CENTRAIS ===")
    for name in [
        "src/brasileirao_bi/config/seasons.py",
        "src/brasileirao_bi/etl/pipeline.py",
        "src/brasileirao_bi/etl/curated.py",
        "src/brasileirao_bi/etl/transform.py",
        "src/brasileirao_bi/etl/views.py",
        "src/brasileirao_bi/etl/transforms/future.py",
        "src/brasileirao_bi/etl/transforms/projection.py",
        "src/brasileirao_bi/etl/transforms/promoted_prior.py",
    ]:
        path = root / name
        print(("OK       " if path.exists() else "AUSENTE  ") + name)


def inspect_bq() -> None:
    print("\n=== BIGQUERY HML: INPUTS PARA 2027 (SOMENTE SELECT) ===")
    try:
        from google.cloud import bigquery
    except ImportError as exc:
        print(f"Biblioteca BigQuery ausente: {exc}")
        raise SystemExit(2)

    client = bigquery.Client(project=PROJECT, location=REGION)
    raw_id = f"{PROJECT}.{DATASET}.raw_matches"
    query = f"""
      SELECT season,
             COUNT(*) AS matches,
             COUNT(DISTINCT match_id) AS distinct_matches,
             COUNTIF(status = 'FINISHED') AS finished,
             COUNT(DISTINCT home_team_id) AS home_teams,
             COUNT(DISTINCT away_team_id) AS away_teams
      FROM `{raw_id}`
      WHERE season BETWEEN 2023 AND @target_season
      GROUP BY season ORDER BY season
    """
    config = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("target_season", "INT64", TARGET_SEASON)
    ])
    rows = list(client.query(query, job_config=config, location=REGION).result())
    print("season | matches | distinct | FINISHED | home teams | away teams")
    by_year = {}
    for r in rows:
        values = (r.season, r.matches, r.distinct_matches, r.finished, r.home_teams, r.away_teams)
        by_year[r.season] = r
        print(" | ".join(str(x) for x in values))
    r2027 = by_year.get(TARGET_SEASON)
    if r2027 is None or r2027.matches == 0:
        print("ATENCAO: nenhuma partida de 2027 em raw_matches. Nao executar transformacoes operacionais de 2027 ainda.")
    elif r2027.matches != 380 or r2027.distinct_matches != 380 or r2027.home_teams != 20 or r2027.away_teams != 20:
        print("ATENCAO: calendario 2027 incompleto/nao validado. Bloquear projecoes operacionais ate auditar.")
    else:
        print("Calendario 2027 aparenta ter 380 jogos e 20 equipes (conferir partidas e mapeamento de IDs).")

    if r2027 is not None and r2027.matches > 0:
        mapping_sql = f"""
          WITH participants AS (
              SELECT home_team_id AS team_id FROM `{raw_id}` WHERE season = @target_season
              UNION DISTINCT
              SELECT away_team_id AS team_id FROM `{raw_id}` WHERE season = @target_season
          )
          SELECT p.team_id, m.club_id
          FROM participants p
          LEFT JOIN `{PROJECT}.{DATASET}.map_club_identity` m
            ON m.source_system = 'football_data'
           AND m.source_identifier = CAST(p.team_id AS STRING)
          WHERE m.club_id IS NULL
          ORDER BY p.team_id
        """
        unknown = list(client.query(mapping_sql, job_config=config, location=REGION).result())
        print(f"IDs participantes de 2027 sem mapeamento: {len(unknown)}")
        for row in unknown:
            print(f"  team_id={row.team_id}")
        if unknown:
            print("BLOQUEAR 2027: atualizar dimensao de clubes antes de projetar.")

    query_tables = f"""
      SELECT table_name, table_type
      FROM `{PROJECT}.{DATASET}.INFORMATION_SCHEMA.TABLES`
      WHERE REGEXP_CONTAINS(table_name, r'(2027|club|prior)')
      ORDER BY table_name
    """
    print("\nTabelas existentes com 2027/club/prior no nome:")
    for r in client.query(query_tables, location=REGION).result():
        print(f"  {r.table_name} ({r.table_type})")
    print("\nPRECHECK FINAL: nenhum CREATE, UPDATE, DELETE ou MERGE foi executado.")


def main() -> int:
    root = Path.cwd()
    if not (root / "src" / "brasileirao_bi").is_dir():
        raise SystemExit("Execute a partir da raiz do repositorio brasileirao-bi")
    verify_hml()
    code_audit(root)
    inspect_bq()
    return 0


if __name__ == "__main__":
    sys.exit(main())
