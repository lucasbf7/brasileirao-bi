import os


def require_hml() -> None:
    project = os.getenv("GCP_PROJECT_ID")
    dataset = os.getenv("BQ_DATASET")

    if project != "brasileirao-bi-analytics" or dataset != "brasileirao_bi_hml":
        raise RuntimeError(
            "Execução de desenvolvimento bloqueada. "
            f"Projeto={project!r}, dataset={dataset!r}. "
            "Esperado: brasileirao-bi-analytics."
            "brasileirao_bi_hml"
        )


def require_open_season_write(season: int, operation: str) -> None:
    """Bloqueia gravacoes operacionais de temporadas encerradas (HML).

    Scripts QA que gravam exclusivamente em qa_* continuam permitidos,
    mas devem executar fora dos entrypoints operacionais.
    """
    require_hml()
    from brasileirao_bi.config.seasons import is_closed_season
    if is_closed_season(int(season)):
        raise RuntimeError(
            f"[BLOQUEADO] {operation}: temporada {season} encerrada. "
            "Nao reconstruir objetos operacionais; use scripts QA isolados."
        )
