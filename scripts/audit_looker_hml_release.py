"""Auditoria READ-ONLY das views sazonais e dos rotulos dos clubes em HML.

Execute a partir da raiz do repositorio, com scripts/env.hml.ps1 carregado:
    python scripts/audit_looker_hml_release.py

Nenhum DDL/DML. Nao acessa a configuracao interna do Looker Studio.
"""
from __future__ import annotations

import os
import re
import sys

from google.cloud import bigquery

EXPECTED = {
    "GCP_PROJECT_ID": "brasileirao-bi-analytics",
    "BQ_DATASET": "brasileirao_bi_hml",
    "BQ_LOCATION": "southamerica-east1",
}
MAX_BYTES = 1024**3


def main() -> int:
    for key, expected in EXPECTED.items():
        actual = os.getenv(key)
        print(f"{key} = {actual!r}")
        if actual != expected:
            raise RuntimeError(f"BLOQUEADO: {key} incorreto (esperado: {expected!r})")

    from brasileirao_bi.bq.client import get_bq_client
    from brasileirao_bi.etl.views import render_seasonal_views

    expected_2026 = {
        name for phase in ("pre", "post")
        for name, _ in render_seasonal_views(2026, phase)
    }
    expected_2027 = {
        name for phase in ("pre", "post")
        for name, _ in render_seasonal_views(2027, phase)
    }
    if len(expected_2026) != 14 or len(expected_2027) != 14:
        raise RuntimeError("Plano sazonal inesperado: esperado 14 views por temporada")

    client = get_bq_client()
    if client.project != EXPECTED["GCP_PROJECT_ID"]:
        raise RuntimeError(f"Cliente fora do projeto HML: {client.project}")

    cfg = bigquery.QueryJobConfig(
        maximum_bytes_billed=MAX_BYTES,
        use_query_cache=False,
    )
    project = EXPECTED["GCP_PROJECT_ID"]
    dataset = EXPECTED["BQ_DATASET"]

    def read(sql: str):
        if not sql.lstrip().upper().startswith("SELECT"):
            raise RuntimeError("BLOQUEADO: apenas SELECT permitido")
        return list(client.query(
            sql, job_config=cfg, location=EXPECTED["BQ_LOCATION"]
        ).result())

    print("\n=== 1. VIEWS EXISTENTES NA HML ===")
    rows = read(f"""
        SELECT table_name, view_definition
        FROM `{project}.{dataset}.INFORMATION_SCHEMA.VIEWS`
        WHERE REGEXP_CONTAINS(table_name, r'^vw_.*_(2026|2027)$')
        ORDER BY table_name
    """)
    definitions = {r.table_name: r.view_definition or "" for r in rows}
    available_2026 = expected_2026.intersection(definitions)
    available_2027 = expected_2027.intersection(definitions)
    missing_2026 = sorted(expected_2026 - available_2026)

    print(f"Views do plano 2026 publicadas na HML: {len(available_2026)}/14")
    for name in missing_2026:
        print(f"[PENDENTE] View 2026 ainda nao criada: {name}")
    print(f"Views do plano 2027 publicadas na HML: {len(available_2027)}/14")
    if available_2027:
        print("[ATENCAO] Views 2027 ja existem; conferir se sao somente testes e dependencias")
        for name in sorted(available_2027):
            print(f"  {name}")
    else:
        print("[OK] Nenhuma view sazonal 2027 publicada prematuramente")

    cross_year = []
    global_dim = []
    prod_refs = []
    for name in sorted(expected_2026 & definitions.keys()):
        sql = definitions[name]
        if re.search(r"(?<!\d)2027(?!\d)", sql):
            cross_year.append(name)
        if re.search(r"\bdim_teams_latest\b", sql, flags=re.I):
            global_dim.append(name)
        if re.search(r"brasileirao-bi-analytics\.brasileirao_bi\.", sql, flags=re.I):
            prod_refs.append(name)
    print(f"Views 2026 com referencia a 2027: {cross_year}")
    print(f"Views 2026 com referencia direta a dim_teams_latest: {global_dim}")
    print(f"Views 2026 com referencia ao dataset PRD: {prod_refs}")

    print("\n=== 2. ROTULOS MATERIALIZADOS DE 2026 ===")
    label = read(f"""
        SELECT
          COUNT(*) AS clubs,
          COUNTIF(name_variants != 1 OR abbr_variants != 1 OR missing_labels > 0) AS unstable,
          SUM(missing_labels) AS missing_rows
        FROM (
          SELECT team_id,
                 COUNT(DISTINCT team_name) AS name_variants,
                 COUNT(DISTINCT team_abbr) AS abbr_variants,
                 COUNTIF(team_name IS NULL OR team_abbr IS NULL) AS missing_labels
          FROM `{project}.{dataset}.fact_matches_running`
          WHERE season = 2026
          GROUP BY team_id
        )
    """)[0]
    print(f"Clubes: {label.clubs}; nomes/siglas instaveis: {label.unstable}; linhas sem rotulo: {label.missing_rows}")
    if (label.clubs, label.unstable, label.missing_rows) == (20, 0, 0):
        print("[OK] Rotulos materializados de 2026 coerentes")
    else:
        print("[ATENCAO] Rotulos historicos exigem revisao")

    changes = read(f"""
        SELECT
          COUNT(*) AS clubs,
          COUNTIF(d.team_id IS NULL) AS absent_from_latest,
          COUNTIF(d.team_id IS NOT NULL AND (
            d.team_name IS DISTINCT FROM f.team_name OR
            d.team_abbr IS DISTINCT FROM f.team_abbr
          )) AS differs_from_latest
        FROM (
          SELECT team_id, ANY_VALUE(team_name) AS team_name,
                 ANY_VALUE(team_abbr) AS team_abbr
          FROM `{project}.{dataset}.fact_matches_running`
          WHERE season = 2026 GROUP BY team_id
        ) f
        LEFT JOIN `{project}.{dataset}.dim_teams_latest` d USING (team_id)
    """)[0]
    print(
        "Comparacao com dim_teams_latest: "
        f"clubes={changes.clubs}, ausentes={changes.absent_from_latest}, "
        f"rotulos_diferentes={changes.differs_from_latest}"
    )
    if changes.absent_from_latest or changes.differs_from_latest:
        print("[ATENCAO] A dimensao global nao equivale ao snapshot de 2026; nao usar para reescrever rotulos historicos")
    else:
        print("[OK] Dimensao global coincide atualmente com os rotulos de 2026")

    print("\n=== 3. CONCLUSAO ===")
    if cross_year or prod_refs or global_dim or label.unstable or label.missing_rows or label.clubs != 20:
        print("[ATENCAO] Foram detectadas dependencias/rotulos que exigem revisao antes do Looker")
    elif missing_2026:
        print("[PENDENTE] Views 2026 nao estao todas materializadas na HML; dry-run anterior nao as publicou")
    else:
        print("[OK] Views 2026 existentes e rotulos coerentes no BigQuery HML")
    print("[MANUAL] Conferir fontes do relatorio Looker Studio duplicado na HML: projeto, dataset, views e parametros")
    print("[BLOQUEADO] Sem calendario 2027, nao homologar PRD nem liberar pipeline --all")
    print("[READ ONLY] Nenhuma escrita efetuada")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"[ERRO] {type(exc).__name__}: {exc}", file=sys.stderr)
        sys.exit(2)
