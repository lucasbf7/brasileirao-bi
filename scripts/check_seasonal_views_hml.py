"""Dry-run das views sazonais contra o BigQuery HML, sem criar objetos.

Uso (na raiz do projeto, apos .\\scripts\\env.hml.ps1):
    python scripts/check_seasonal_views_hml.py

Valida:
- templates 2026/2027, nomes, referencias cruzadas;
- as 12 views de entrada da temporada 2026 contra os esquemas reais;
- dependencias de views sao expandidas em subconsultas em memoria;
- nenhuma DDL/DML executada, apenas consultas BigQuery com dry_run=True.

Nao testa Monte Carlo, views pos-simulacao ou conteudo das projecoes.
"""
from __future__ import annotations

import os
import re
import sys
from collections.abc import Mapping

from google.cloud import bigquery

from brasileirao_bi.bq.client import get_bq_client, table_id
from brasileirao_bi.etl.views import render_seasonal_views

EXPECTED = {
    "GCP_PROJECT_ID": "brasileirao-bi-analytics",
    "BQ_DATASET": "brasileirao_bi_hml",
    "BQ_LOCATION": "southamerica-east1",
}
HEADER_RE = re.compile(
    r"^\s*CREATE\s+OR\s+REPLACE\s+VIEW\s+`[^`]+`\s+AS\s+",
    flags=re.IGNORECASE | re.DOTALL,
)


def require_safe_env() -> None:
    for key, expected in EXPECTED.items():
        actual = os.environ.get(key)
        print(f"{key} = {actual!r}")
        if actual != expected:
            raise RuntimeError(f"BLOQUEADO: {key}={actual!r}; esperado={expected!r}")


def split_view_body(view_name: str, ddl: str) -> str:
    if not HEADER_RE.match(ddl):
        raise AssertionError(f"DDL de view inesperada: {view_name}")
    return HEADER_RE.sub("", ddl, count=1).strip().rstrip(";")


def expand_view(
    name: str,
    bodies: Mapping[str, str],
    stack: tuple[str, ...] = (),
) -> str:
    """Troca referencias a views geradas por subconsultas, sem criar views HML."""
    if name in stack:
        raise AssertionError("Ciclo de dependencias: " + " -> ".join(stack + (name,)))
    if name not in bodies:
        raise KeyError(f"View nao encontrada no plano: {name}")

    body = bodies[name]
    # Substituir as dependencias diretamente referenciadas no SQL.
    for dep in bodies:
        quoted_ref = f"`{table_id(dep)}`"
        if quoted_ref in body:
            nested = expand_view(dep, bodies, stack + (name,))
            body = body.replace(quoted_ref, f"(\n{nested}\n)")
    return body


def main() -> int:
    require_safe_env()
    print("\n[1/3] Validando geracao de views 2026 e 2027...")
    for year in (2026, 2027):
        rendered = (render_seasonal_views(year, "pre")
                    + render_seasonal_views(year, "post"))
        names = [name for name, _ in rendered]
        if len(names) != 14 or len(set(names)) != 14:
            raise AssertionError(f"{year}: esperado 14 nomes unicos; recebido {len(names)}")
        for name, ddl in rendered:
            if not name.endswith(f"_{year}"):
                raise AssertionError(f"Destino errado: {name}")
            if year == 2027 and re.search(r"(?<!\d)2026(?!\d)", ddl):
                raise AssertionError(f"Referencia indevida a 2026: {name}")
            split_view_body(name, ddl)
        print(f"[OK] {year}: {len(names)} templates com nomes e cabecalhos validos")

    print("\n[2/3] Preparando dry-runs de 2026...")
    rendered_pre = render_seasonal_views(2026, "pre")
    bodies = {name: split_view_body(name, ddl) for name, ddl in rendered_pre}
    client = get_bq_client()
    failed: list[tuple[str, str]] = []
    tested = 0
    for name in bodies:
        try:
            expanded = expand_view(name, bodies)
            # Nenhum DDL: SQL de SELECT, job configurado com dry_run=True.
            sql = f"SELECT * FROM (\n{expanded}\n) LIMIT 0"
            config = bigquery.QueryJobConfig(dry_run=True, use_query_cache=False)
            job = client.query(
                sql,
                job_config=config,
                location=EXPECTED["BQ_LOCATION"],
            )
            tested += 1
            mb = (job.total_bytes_processed or 0) / (1024 * 1024)
            print(f"[OK] {name}: sintaxe/esquema validos; estimativa {mb:.1f} MiB")
        except Exception as exc:
            failed.append((name, f"{type(exc).__name__}: {exc}"))
            print(f"[FALHA] {name}: {type(exc).__name__}: {exc}")

    print("\n[3/3] Resultado")
    if failed:
        print(f"{len(failed)}/{len(bodies)} views precisam de revisao:")
        for name, error in failed:
            print(f" - {name}: {error}")
        print("Nenhum objeto foi criado ou modificado por este teste.")
        return 1

    print(f"[OK] {tested} views de entrada aprovadas no dry-run do BigQuery HML.")
    print("[OK] 2027 validado estruturalmente, sem requerer calendario.")
    print("[OK] Somente dry-run de SELECT; nenhuma escrita em BigQuery.")
    print("Pendente: simulacao Monte Carlo e 2 views de saida.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
