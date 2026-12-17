"""Smoke offline: bloqueios de escrita operacional apos fechamento de temporada.

Nao escreve no BigQuery. Temporada 2026 deve ser imutavel; QA e --plan seguem.
Reexecutavel: python scripts/smoke_closed_season_guards.py
"""
from __future__ import annotations
import os
import subprocess
import sys
from pathlib import Path

EXPECTED = {
    "GCP_PROJECT_ID": "brasileirao-bi-analytics",
    "BQ_DATASET": "brasileirao_bi_hml",
    "BQ_LOCATION": "southamerica-east1",
}
for key, value in EXPECTED.items():
    if os.environ.get(key) != value:
        raise RuntimeError(f"[BLOQUEADO] Ambiente invalido: {key}={os.environ.get(key)!r}")


def blocked(fn, name: str) -> None:
    try:
        fn()
    except RuntimeError as exc:
        if "bloqueado" not in str(exc).lower():
            raise AssertionError(f"Bloqueio inesperado em {name}: {exc}") from exc
        print(f"[OK] Bloqueado: {name}")
    else:
        raise AssertionError(f"Falha de protecao: {name} foi liberado")


def run_season(year: int) -> None:
    # Dependencias de BigQuery nao sao usadas no smoke; stub somente se SDK ausente.
    try:
        from google.cloud import bigquery  # noqa: F401
    except ImportError:
        import types
        google = sys.modules.setdefault("google", types.ModuleType("google"))
        cloud = sys.modules.setdefault("google.cloud", types.ModuleType("google.cloud"))
        bq = types.ModuleType("google.cloud.bigquery")
        bq.Client = type("Client", (), {})
        bq.LoadJobConfig = type("LoadJobConfig", (), {})
        cloud.bigquery = bq
        google.cloud = cloud
        sys.modules["google.cloud.bigquery"] = bq

    from brasileirao_bi.config.seasons import CURRENT_SEASON
    from brasileirao_bi.config.environment import require_open_season_write
    from brasileirao_bi.etl import transform, curated, views, monte_carlo
    from brasileirao_bi.etl.transforms import mart, promoted_prior, promoted_prior_integration

    assert CURRENT_SEASON == year, (CURRENT_SEASON, year)
    assert transform.main(["--all", "--plan"]) == 0
    assert len(views.run_seasonal_analytics(None, season=year, execute=False)) == 16
    print(f"[OK] {year}: --plan e plano de views funcionam sem escrita")

    if year == 2027:
        require_open_season_write(year, "TESTE 2027")
        blocked(lambda: transform.main(["--all"]), "TRANSFORM 2027 --all continua bloqueado")
        return

    blocked(lambda: require_open_season_write(year, "TESTE 2026"), "guard central")
    blocked(lambda: transform.main(["--all"]), "transform --all")
    blocked(lambda: transform.main(["--steps", "agg_promoted_prior"]), "transform prior direto 2026")
    blocked(lambda: curated.run_curated_layer(None), "curated diretamente")
    blocked(lambda: views.run_views_layer(None), "views legadas diretamente")
    blocked(lambda: views.run_seasonal_views_layer(None, season=year, phase="pre", execute=True), "views pre diretamente")
    blocked(lambda: views.run_seasonal_analytics(None, season=year, execute=True), "views+MC integrados")
    blocked(lambda: monte_carlo.run_monte_carlo(None, season=year), "monte carlo direto")
    blocked(lambda: monte_carlo.upload_dataframe(None, None, "monte_carlo_results_2026"), "upload MC direto")
    blocked(lambda: promoted_prior.create_agg_promoted_prior(None, season=year), "prior operacao direta")
    blocked(lambda: promoted_prior_integration.apply_dynamic_promoted_prior(
        None, source_running="fact_matches_running", target_table="dim_future_matches_enriched", season=year,
    ), "prior UPDATE operacional")
    blocked(lambda: mart.run_query(
        None,
        "CREATE OR REPLACE TABLE `brasileirao-bi-analytics.brasileirao_bi_hml.matches_enriched` AS SELECT 1",
        "matches_enriched",
    ), "mart.run_query tabela operacional")

    class ClientStub:
        def __init__(self): self.calls = 0
        def query(self, query):
            self.calls += 1
            return self
        def result(self): return []
    client = ClientStub()
    mart.run_query(client,
        "CREATE OR REPLACE TABLE `brasileirao-bi-analytics.brasileirao_bi_hml.qa_guard_smoke` AS SELECT 1",
        "qa_guard_smoke",
    )
    assert client.calls == 1
    print("[OK] QA: tabela qa_* autorizada via cliente simulado; nenhuma escrita real")


def main() -> None:
    if os.environ.get("_BRB_GUARD_CHILD") == "1":
        run_season(int(os.environ["BRASILEIRAO_CURRENT_SEASON"]))
    else:
        root = Path(__file__).resolve().parents[1]
        for year in (2026, 2027):
            env = os.environ.copy()
            env["BRASILEIRAO_CURRENT_SEASON"] = str(year)
            env["_BRB_GUARD_CHILD"] = "1"
            subprocess.run([sys.executable, str(Path(__file__).resolve())],
                           env=env, cwd=root, check=True)
        print("[OK] Smoke de guardas concluido. BigQuery nao acessado.")


if __name__ == "__main__":
    main()
