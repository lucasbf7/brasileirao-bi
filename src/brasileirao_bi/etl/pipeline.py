from __future__ import annotations

import argparse

from brasileirao_bi.bq.client import get_bq_client
from brasileirao_bi.etl.extract import extract_raw
from brasileirao_bi.etl.load_bq import load_raw_tables
from brasileirao_bi.etl.curated import run_curated_layer
from brasileirao_bi.etl.transform import main as transform_main
from brasileirao_bi.etl.views import run_seasonal_analytics
from brasileirao_bi.config.environment import require_hml
from brasileirao_bi.config.seasons import (
    CURRENT_SEASON,
    CLOSED_SEASONS,
)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--extract", action="store_true")
    parser.add_argument("--load", action="store_true")
    parser.add_argument("--curated", action="store_true")
    parser.add_argument("--transform", action="store_true")
    parser.add_argument(
        "--monte_carlo", action="store_true",
        help="Executa views de entrada, Monte Carlo e views de saida (fluxo integrado).",
    )
    parser.add_argument(
        "--views", action="store_true",
        help="Executa o fluxo analitico integrado; nao recria apenas as views.",
    )
    parser.add_argument("--all", action="store_true")
    args = parser.parse_args(argv)

    do_all = args.all or not (
        args.extract
        or args.load
        or args.curated
        or args.transform
        or args.monte_carlo
        or args.views
    )

    # Em 2027, somente extract/load/curated são habilitados.
    # CURATED faz precheck de calendário + identidade ANTES de escrever.
    # --all, TRANSFORM completo, Monte Carlo e views continuam bloqueados.
    if CURRENT_SEASON != 2026 and (
        do_all or args.transform or args.monte_carlo or args.views
    ):
        raise RuntimeError(
            f"Temporada {CURRENT_SEASON}: --all, --transform, "
            "--monte_carlo e --views continuam bloqueados. "
            "Somente --extract, --load e --curated estão liberados "
            "sob validação HML."
        )

    # Não reconstruir todo o pipeline automaticamente
    # após o fechamento da temporada.
    if do_all and CURRENT_SEASON in CLOSED_SEASONS:
        print(
            f"[SKIP] Temporada {CURRENT_SEASON} encerrada. "
            "Pipeline automático suspenso."
        )
        return 0

    # Evita reconstruir a temporada encerrada por flags explicitas.
    # Backtests de 2026 usam scripts de QA isolados, sem alterar o pipeline.
    if CURRENT_SEASON in CLOSED_SEASONS:
        raise RuntimeError(
            f"Temporada {CURRENT_SEASON} encerrada: pipeline operacional "
            "bloqueado para comandos explicitos. Use scripts de QA isolados."
        )

    # Protege todas as escritas desta branch antes da ingestão/curated.
    require_hml()

    if do_all or args.extract:
        extract_raw()

    if do_all or args.load:
        load_raw_tables()

    if do_all or args.curated:
        client = get_bq_client()
        run_curated_layer(client)

    if do_all or args.transform:
        transform_main(["--all"])

    # Execucao analitica unica: views de entrada -> Monte Carlo -> views de saida.
    # --monte_carlo e --views sao aliases do fluxo completo para impedir
    # dependencias ausentes, views antigas ou resultados de MC defasados.
    # Em 2027, o guard acima segue bloqueando a execucao operacional.
    if do_all or args.monte_carlo or args.views:
        client = get_bq_client()
        run_seasonal_analytics(
            client, season=CURRENT_SEASON, execute=True
        )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
