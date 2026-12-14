"""Smoke test offline: execucao nao consulta nem modifica o BigQuery.

Rodar com PYTHONPATH=src ou instalacao editavel na venv.
"""
from __future__ import annotations

import os
import pandas as pd

from brasileirao_bi.etl.views import render_seasonal_views
from brasileirao_bi.etl.monte_carlo import run_simulations


def main():
    # Renderizar 2026 e 2027 sem compartilhar nomes de views.
    for season in (2026, 2027):
        queries = render_seasonal_views(season, "pre") + render_seasonal_views(
            season, "post"
        )
        names = [name for name, _ in queries]
        assert len(names) == len(set(names)) == 14
        assert all(name.endswith(f"_{season}") for name in names)
        assert all(f".vw_" in sql for _, sql in queries)
        assert all("{season}" not in sql for _, sql in queries)
        if season == 2027:
            # SQL de 2027 nao pode referenciar tables/views de 2026.
            for name, sql in queries:
                assert "2026" not in sql, f"Referencia cruzada em {name}"
        print(f"[OK] {season}: {len(queries)} views geradas sem escrita")

    cols = []
    for season in (2026, 2027):
        clubs = pd.DataFrame(
            [
                {
                    "season": season,
                    "team_id": 1001 + i,
                    "team_name": f"Time {i + 1}",
                    "team_short_name": f"T{i + 1}",
                    "team_abbr": f"T{i + 1}",
                    "points": i * 2,
                    "wins": i // 2,
                    "goal_diff": 0,
                    "goals_for": 0,
                }
                for i in range(20)
            ]
        )
        remaining = pd.DataFrame(
            [
                dict(season=season, match_id=1, home_team_id=1001,
                     away_team_id=1002, home_expected_result="Vitória",
                     away_expected_result="Derrota"),
                dict(season=season, match_id=2, home_team_id=1003,
                     away_team_id=1004, home_expected_result="Empate",
                     away_expected_result="Empate"),
            ]
        )
        summary, distribution = run_simulations(
            clubs, remaining, n_sims=100, seed=42, season=season
        )
        assert len(summary) == 20
        assert summary["season"].eq(season).all()
        assert distribution["season"].eq(season).all()
        assert (distribution.groupby("team_id")["sim_count"].sum() == 100).all()
        assert summary["prob_titulo"].sum() == 1.0
        cols.append((summary, distribution))
        print(f"[OK] {season}: 100 simulacoes, 20 clubes e distribuicoes validas")

    # O ano nao deve afetar o resultado da simulacao com a mesma seed.
    pd.testing.assert_series_equal(
        cols[0][0]["avg_final_points"], cols[1][0]["avg_final_points"]
    )
    print("[OK] Sem mudanca no algoritmo por alteracao de temporada")
    print("[OK] Testes locais concluidos; nenhuma operacao BigQuery foi feita")


if __name__ == "__main__":
    main()
