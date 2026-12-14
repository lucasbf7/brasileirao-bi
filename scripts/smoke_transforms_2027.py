"""Teste offline da migracao da camada TRANSFORM (sem BigQuery nem DDL).

Uso no PowerShell HML: python scripts/smoke_transforms_2027.py
Valida SQLs gerados, dependencias, isolamentos 2026/2027, prior, plano e guarda.
"""
from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
ENV_EXPECTED = {
    "GCP_PROJECT_ID": "brasileirao-bi-analytics",
    "BQ_DATASET": "brasileirao_bi_hml",
    "BQ_LOCATION": "southamerica-east1",
}


def check_env() -> None:
    for key, value in ENV_EXPECTED.items():
        if os.environ.get(key) != value:
            raise RuntimeError(f"BLOQUEADO: {key} nao e HML, atual={os.environ.get(key)!r}")


def run_for_season(season: int) -> None:
    if os.environ.get("_BRB_SMOKE_CHILD") != "yes":
        raise RuntimeError("Child process not set")
    if int(os.environ["BRASILEIRAO_CURRENT_SEASON"]) != season:
        raise RuntimeError("Temporada divergente")

    # Opcional no ambiente sem SDK: criar stub somente para importar a tipagem.
    try:
        from google.cloud import bigquery  # noqa: F401
    except ImportError:
        import types
        google = sys.modules.setdefault("google", types.ModuleType("google"))
        cloud = sys.modules.setdefault("google.cloud", types.ModuleType("google.cloud"))
        bq = types.ModuleType("google.cloud.bigquery")
        bq.Client = type("Client", (), {})
        bq.QueryJobConfig = type("QueryJobConfig", (), {})
        bq.ScalarQueryParameter = type("ScalarQueryParameter", (), {})
        cloud.bigquery = bq
        google.cloud = cloud
        sys.modules["google.cloud.bigquery"] = bq

    sys.path.insert(0, str(SRC))
    from brasileirao_bi.config.seasons import (
        CURRENT_SEASON, model_history_sql, model_table_name,
    )
    from brasileirao_bi.etl.transforms import mart, hist, form, opponent, future, projection
    from brasileirao_bi.etl.transforms import promoted_prior_integration
    from brasileirao_bi.etl import transform, views

    assert CURRENT_SEASON == season
    history = model_history_sql()
    if season == 2026:
        assert history == "2023, 2024, 2025"
    else:
        assert history == "2023, 2024, 2025, 2026"

    def t(base: str) -> str:
        return model_table_name(base, season)

    captures: list[tuple[str, str]] = []
    def capture(client, query: str, target: str) -> None:
        assert f"`brasileirao-bi-analytics.brasileirao_bi_hml.{target}`" in query.split(" AS", 1)[0], target
        captures.append((target, query))

    modules = (mart, hist, form, opponent, future, projection)
    original_captures = [m.run_query for m in modules]
    original_apply = promoted_prior_integration.apply_dynamic_promoted_prior
    applied = []
    try:
        for m in modules:
            m.run_query = capture
        promoted_prior_integration.apply_dynamic_promoted_prior = lambda client, **kw: applied.append(kw)

        mart.create_matches_enriched(None)
        mart.create_fact_matches_running(None)
        hist.create_agg_hist_local(None)
        hist.create_agg_hist_adv_local(None)
        form.create_agg_form_current(None)
        opponent.create_agg_opponent_score(None)
        future.create_dim_future_matches_enriched(None)
        projection.create_fact_projection_matches(None)
        projection.create_fact_projection_micro(None)
    finally:
        for m, fn in zip(modules, original_captures):
            m.run_query = fn
        promoted_prior_integration.apply_dynamic_promoted_prior = original_apply

    labels = [label for label, _ in captures]
    expected = [t(x) for x in (
        "matches_enriched", "fact_matches_running", "agg_hist_local",
        "agg_hist_adv_local", "agg_form", "agg_opponent_score",
        "dim_future_matches_enriched", "fact_projection_matches", "fact_projection_micro",
    )]
    assert labels == expected, (labels, expected)
    sql = dict(captures)

    def ref(name: str) -> str:
        return f"`brasileirao-bi-analytics.brasileirao_bi_hml.{t(name)}`"

    assert ref("matches_enriched") in sql[t("fact_matches_running")]
    for key in ("agg_hist_local", "agg_hist_adv_local", "agg_opponent_score"):
        assert ref("fact_matches_running") in sql[t(key)]
        assert history in sql[t(key)]
    assert ref("agg_hist_local") in sql[t("agg_opponent_score")]
    assert ref("fact_matches_running") in sql[t("agg_form")]
    for key in ("agg_hist_local", "agg_hist_adv_local", "agg_opponent_score", "agg_form", "fact_matches_running"):
        assert ref(key) in sql[t("dim_future_matches_enriched")]
    assert ref("dim_future_matches_enriched") in sql[t("fact_projection_matches")]
    for key in ("fact_matches_running", "fact_projection_matches"):
        assert ref(key) in sql[t("fact_projection_micro")]
    assert len(applied) == 1
    assert applied[0]["source_running"] == t("fact_matches_running")
    assert applied[0]["target_table"] == t("dim_future_matches_enriched")
    assert applied[0]["season"] == season
    if season == 2027:
        assert "WHERE season BETWEEN 2023 AND 2027" in sql[t("matches_enriched")]
    print(f"[OK] {season}: nove etapas SQL corretas e prior conectado, sem escrita")

    rendered = views.render_seasonal_views(season, "pre") + views.render_seasonal_views(season, "post")
    assert len(rendered) == 14
    assert len({name for name, _ in rendered}) == 14
    for name, query in rendered:
        assert name.endswith(f"_{season}")
        if season == 2027:
            for base in ("matches_enriched", "fact_matches_running", "fact_projection_matches", "fact_projection_micro"):
                assert f".{{{base}}}" not in query
                assert f".{base}`" not in query, (name, base)
    assert len(views.run_seasonal_analytics(None, season=season, execute=False)) == 16
    print(f"[OK] {season}: 14 views isoladas e plano analitico de 16 etapas")

    rc = transform.main(["--all", "--plan"])
    assert rc == 0
    if season == 2027:
        try:
            transform.main(["--all"])
        except RuntimeError as exc:
            assert "bloqueado" in str(exc).lower()
        else:
            raise AssertionError("Transform 2027 --all foi liberado sem validacao!")
        print("[OK] 2027: --all continua bloqueado e --plan permanece offline")
    print(f"[OK] {season}: smoke concluido")


def main() -> int:
    check_env()
    if os.environ.get("_BRB_SMOKE_CHILD") == "yes":
        run_for_season(int(os.environ["BRASILEIRAO_CURRENT_SEASON"]))
    else:
        for season in (2026, 2027):
            env = dict(os.environ)
            env["BRASILEIRAO_CURRENT_SEASON"] = str(season)
            env["_BRB_SMOKE_CHILD"] = "yes"
            subprocess.run([sys.executable, __file__], env=env, cwd=ROOT, check=True)
        print("[OK] Todos os testes offline passaram. Nenhuma operacao BigQuery.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
