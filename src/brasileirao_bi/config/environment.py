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
