"""Regressao offline: PPJ e resultado esperado usam os mesmos limiares.

Executar: python tests/test_prior_matchup_consistency.py
Nao importa google.cloud e nao acessa BigQuery.
"""
from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FUTURE = (ROOT / "src/brasileirao_bi/etl/transforms/future.py").read_text(
    encoding="utf-8-sig"
)
PRIOR = (ROOT / "src/brasileirao_bi/etl/transforms/promoted_prior_integration.py").read_text(
    encoding="utf-8-sig"
)


def thresholds(sql: str) -> list[tuple[str, str]]:
    return re.findall(
        r"WHEN\s+(?:[A-Za-z_]+\.)?categoria_matchup\s*=\s*'([^']+)'\s+THEN\s+([0-9.]+)",
        sql,
    )


def main() -> None:
    assert thresholds(FUTURE) == [
        ("Freguês", "1.8"),
        ("Neutro", "2.0"),
        ("Carrasco", "2.2"),
    ], "Limiar original de future.py mudou; revisar teste"
    assert thresholds(PRIOR) == thresholds(FUTURE) * 2, (
        "O UPDATE/ASSERT do prior nao reproduzem os limiares de future.py"
    )
    assert "WHEN s.ppj_final_previsao >= 1.2 THEN 'Empate'" in FUTURE
    assert PRIOR.count("WHEN d.ppj_final_previsao >= 1.2 THEN 'Empate'") == 2
    assert FUTURE.count("END AS resultado_esperado_matchup") == 1

    start = PRIOR.index('    UPDATE `{target}` d')
    next_start = PRIOR.index('    UPDATE `{target}` d', start + 1)
    assert "ppj_final_previsao = CASE" in PRIOR[start:next_start]
    assert "SET resultado_esperado_matchup = CASE" in PRIOR[next_start:]
    after = PRIOR[next_start:]
    end = after.index("    ASSERT NOT EXISTS (")
    update = after[:end]
    assert "FROM stg_promoted_prior s" in update
    for clause in (
        "WHERE d.season = {year}",
        "AND d.team_id = s.team_id",
        "AND d.ppj_hist_adv_local IS NULL",
        "AND d.ppj_hist_fallback_local IS NULL",
    ):
        assert clause in update, f"Filtro ausente no UPDATE: {clause}"
    assert "d.resultado_esperado_matchup IS DISTINCT FROM CASE" in after
    compile(PRIOR, "promoted_prior_integration.py", "exec")
    print("[OK] Limiares identicos a future.py (vitoria/empate/derrota)")
    print("[OK] Atualizacao ocorre apos o PPJ e so nos promovidos elegiveis")
    print("[OK] ASSERT verifica coerencia depois da atualizacao")
    print("[OK] Sem acesso ao BigQuery")


if __name__ == "__main__":
    main()
