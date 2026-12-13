"""Configuração central de temporadas do Brasileirão BI."""

import os

COMPETITION = "BSA"

# Temporada operacional atualmente publicada.
# Alterar apenas após validar a nova temporada.
CURRENT_SEASON = int(os.getenv("BRASILEIRAO_CURRENT_SEASON", "2026"))

# Temporadas já encerradas e preservadas.
HISTORICAL_API_SEASONS = (
    2023,
    2024,
    2025,
    2026,
)

HISTORICAL_CSV_START = 2003
HISTORICAL_CSV_END = 2019
CLOSED_SEASONS = (2023, 2024, 2025, 2026)


def is_closed_season(season: int) -> bool:
    return season in CLOSED_SEASONS


def get_extract_seasons() -> list[int]:
    """Retorna somente a temporada operacional."""
    return [CURRENT_SEASON]


def validate_current_season() -> None:
    if CURRENT_SEASON < 2026:
        raise ValueError(f"Temporada operacional inválida: {CURRENT_SEASON}")


def operational_table_name(
    base_name: str,
    season: int | None = None,
) -> str:
    year = CURRENT_SEASON if season is None else season

    if not 2003 <= year <= 2100:
        raise ValueError(f"Temporada inválida: {year}")

    return f"{base_name}_{year}"
