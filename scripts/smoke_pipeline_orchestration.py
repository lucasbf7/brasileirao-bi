"""Smoke offline da orquestracao do pipeline: NAO acessa BigQuery nem arquivos.
Executar na raiz do repositorio: python scripts/smoke_pipeline_orchestration.py
"""
from __future__ import annotations

from contextlib import redirect_stdout
import importlib.util
from io import StringIO
from pathlib import Path
import sys
import types
from unittest.mock import patch

PIPELINE = Path("src/brasileirao_bi/etl/pipeline.py")


def make_module(name, **attrs):
    module = types.ModuleType(name)
    for key, value in attrs.items():
        setattr(module, key, value)
    return module


def run_case(year: int, closed: tuple[int, ...], args: list[str],
             *, fail_hml: bool = False):
    calls = []
    client = object()

    def record(name, result=None):
        def wrapper(*a, **kw):
            calls.append((name, a, kw))
            return result
        return wrapper

    def check_hml():
        calls.append(("hml", (), {}))
        if fail_hml:
            raise RuntimeError("HML obrigatoria")

    modules = {}
    for pkg in (
        "brasileirao_bi", "brasileirao_bi.bq",
        "brasileirao_bi.etl", "brasileirao_bi.config",
    ):
        entry = make_module(pkg)
        entry.__path__ = []
        modules[pkg] = entry
    modules["brasileirao_bi.bq.client"] = make_module(
        "brasileirao_bi.bq.client", get_bq_client=record("client", client)
    )
    modules["brasileirao_bi.etl.extract"] = make_module(
        "brasileirao_bi.etl.extract", extract_raw=record("extract")
    )
    modules["brasileirao_bi.etl.load_bq"] = make_module(
        "brasileirao_bi.etl.load_bq", load_raw_tables=record("load")
    )
    modules["brasileirao_bi.etl.curated"] = make_module(
        "brasileirao_bi.etl.curated", run_curated_layer=record("curated")
    )
    modules["brasileirao_bi.etl.transform"] = make_module(
        "brasileirao_bi.etl.transform", main=record("transform", 0)
    )
    modules["brasileirao_bi.etl.views"] = make_module(
        "brasileirao_bi.etl.views", run_seasonal_analytics=record("analytics", [])
    )
    modules["brasileirao_bi.config.environment"] = make_module(
        "brasileirao_bi.config.environment", require_hml=check_hml
    )
    modules["brasileirao_bi.config.seasons"] = make_module(
        "brasileirao_bi.config.seasons", CURRENT_SEASON=year,
        CLOSED_SEASONS=closed,
    )
    with patch.dict(sys.modules, modules):
        spec = importlib.util.spec_from_file_location("_pipeline_qa_module", PIPELINE)
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        try:
            with redirect_stdout(StringIO()):
                value = module.main(args)
        except RuntimeError as error:
            return calls, error
        return calls, value


def names(calls):
    return [name for name, _, _ in calls]


def expect_blocked(year, closed, args, fragment):
    calls, result = run_case(year, closed, args)
    assert isinstance(result, RuntimeError), (args, result)
    assert fragment in str(result), (args, str(result))
    assert not calls, (args, names(calls))


def main():
    assert PIPELINE.exists(), f"Arquivo nao encontrado: {PIPELINE}"

    # Ano fechado: --all retorna SKIP; comandos explicitos nao podem escrever.
    calls, result = run_case(2026, (2023, 2024, 2025, 2026), ["--all"])
    assert result == 0 and not calls
    for flag in ("--extract", "--load", "--curated", "--transform",
                 "--monte_carlo", "--views"):
        expect_blocked(2026, (2023, 2024, 2025, 2026), [flag], "encerrada")
    print("[OK] 2026 encerrada: --all SKIP; escritas explicitas bloqueadas")

    # 2027 continua fechado para orquestracao ate migrar TRANSFORM.
    for flags in (["--all"], [], ["--transform"],
                  ["--monte_carlo"], ["--views"]):
        expect_blocked(2027, (2026,), flags, "bloqueados")
    print("[OK] 2027: --all/transform/analytics bloqueados na orquestracao")

    # Curated em 2027 passa pela protecao HML (precheck real esta em curated.py).
    calls, result = run_case(2027, (2026,), ["--curated"])
    assert result == 0 and names(calls) == ["hml", "client", "curated"]
    calls, result = run_case(2027, (2026,), ["--curated"], fail_hml=True)
    assert isinstance(result, RuntimeError)
    assert names(calls) == ["hml"]
    print("[OK] HML exigida antes de qualquer etapa Curated")

    # Simula uma temporada ativa (sem efetuar consultas) para inspecionar a ordem.
    calls, result = run_case(2026, (), ["--all"])
    assert result == 0, result
    assert names(calls) == [
        "hml", "extract", "load", "client", "curated", "transform",
        "client", "analytics",
    ], names(calls)
    analytics = [call for call in calls if call[0] == "analytics"]
    assert len(analytics) == 1
    assert analytics[0][2] == {"season": 2026, "execute": True}
    print("[OK] Pipeline completo: curated -> transform -> analytics integrado")

    for flags in (["--monte_carlo"], ["--views"],
                  ["--monte_carlo", "--views"]):
        calls, result = run_case(2026, (), flags)
        assert result == 0
        assert names(calls) == ["hml", "client", "analytics"], names(calls)
    print("[OK] Ambos flags acionam apenas uma vez a sequencia integrada")
    print("[OK] Smoke offline concluido; nenhuma conexao com BigQuery")


if __name__ == "__main__":
    main()
