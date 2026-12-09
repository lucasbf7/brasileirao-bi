from __future__ import annotations

import argparse
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from google.cloud import bigquery

from brasileirao_bi.bq.client import get_bq_client, table_id


ROOT = Path(__file__).resolve().parents[3]
DEFAULT_CSV = ROOT / "data" / "historical" / "brasileirao_2003_2019.csv"
DESTINATION = "raw_historical_standings"

COLUMN_ALIASES = {
    "year": "season",
    "ano": "season",
    "team": "team_name",
    "club": "team_name",
    "time": "team_name",
    "perc_points_won": "per_points_won",
}

INT_COLUMNS = [
    "season", "position", "points", "games", "victories", "draws", "losses",
    "goals_scored", "goals_against", "goals_difference",
]
REQUIRED_COLUMNS = ["season", "team_name", *INT_COLUMNS[1:]]

# Correções conferidas: preservar o CSV de origem sem alterações.
# (temporada, clube) -> campos que precisam ser corrigidos.
HISTORICAL_CORRECTIONS = {
    (2003, "Grêmio"): {"goals_difference": -14},
    (2004, "Coritiba"): {"goals_difference": 5},
    (2004, "São Caetano"): {"goals_difference": 16},
    (2006, "Flamengo"): {"goals_difference": -4},
    (2006, "Atlético Paranaense"): {"goals_difference": -1},
    (2019, "Bahia"): {
        "goals_scored": 44,
        "goals_against": 43,
        "goals_difference": 1,
    },
}

# Ajustes na pontuação oficial já verificados pelo usuário.
# Não alterar o total de pontos; a diferença em relação a 3V+E é documentada.
EXPECTED_POINTS_ADJUSTMENTS = {
    (2003, "São Caetano"): 3,
    (2003, "Internacional"): 2,
    (2003, "Corinthians"): 2,
    (2003, "Juventude"): 3,
    (2003, "Fluminense"): 2,
    (2003, "Ponte Preta"): -1,
    (2003, "Paysandu"): -8,
    (2004, "São Caetano"): -24,
    (2010, "Grêmio Prudente"): -3,
    (2013, "Flamengo"): -4,
    (2013, "Portuguesa"): -4,
    (2016, "Santa Cruz"): -3,
    (2018, "Sport"): -3,
}


def read_historical_csv(path: Path) -> pd.DataFrame:
    if not path.exists():
        raise FileNotFoundError(f"CSV não encontrado: {path}")

    try:
        df = pd.read_csv(path, sep=";", encoding="utf-8-sig")
    except UnicodeDecodeError:
        df = pd.read_csv(path, sep=";", encoding="latin-1")

    df.columns = (
        df.columns.astype(str)
        .str.replace("\ufeff", "", regex=False)
        .str.strip()
        .str.lower()
        .str.replace(" ", "_", regex=False)
    )
    df = df.rename(columns=COLUMN_ALIASES)

    missing = [col for col in REQUIRED_COLUMNS if col not in df.columns]
    if missing:
        raise ValueError(
            f"Colunas obrigatórias ausentes: {missing}. "
            f"Encontradas: {df.columns.tolist()}"
        )

    df["team_name"] = (
        df["team_name"].astype("string")
        .str.replace("\u00a0", " ", regex=False)
        .str.strip()
    )
    df["goals_difference"] = (
        df["goals_difference"].astype("string")
        .str.replace("–", "-", regex=False)
        .str.replace("−", "-", regex=False)
        .str.strip()
    )

    for col in INT_COLUMNS:
        df[col] = pd.to_numeric(df[col], errors="raise").astype("int64")

    if "per_points_won" in df.columns:
        df["per_points_won"] = pd.to_numeric(
            df["per_points_won"].astype("string")
            .str.replace("%", "", regex=False)
            .str.replace(",", ".", regex=False)
            .str.strip(),
            errors="raise",
        ).astype("float64")
    else:
        df["per_points_won"] = 100 * df["points"] / (3 * df["games"])

    df["source_name"] = "kaggle_historical_standings"
    df["ingested_at"] = datetime.now(timezone.utc)
    return df


def apply_historical_corrections(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()

    for (season, team), changes in HISTORICAL_CORRECTIONS.items():
        mask = df["season"].eq(season) & df["team_name"].eq(team)
        if int(mask.sum()) != 1:
            raise ValueError(
                f"Correção exige um registro, mas encontrou {int(mask.sum())}: "
                f"{season} - {team}"
            )
        for column, corrected_value in changes.items():
            df.loc[mask, column] = corrected_value

    # Pontos oficiais podem incluir penalidades e outros ajustes administrativos.
    df["points_on_field"] = 3 * df["victories"] + df["draws"]
    df["points_adjustment"] = df["points"] - df["points_on_field"]
    df["ppj"] = df["points"] / df["games"]

    return df[
        REQUIRED_COLUMNS
        + [
            "per_points_won", "ppj", "points_on_field",
            "points_adjustment", "source_name", "ingested_at",
        ]
    ].copy()


def validate_historical(df: pd.DataFrame) -> None:
    if df.empty:
        raise ValueError("CSV vazio.")

    if df[REQUIRED_COLUMNS].isna().any().any():
        raise ValueError("Há valores obrigatórios nulos.")
    if df["team_name"].str.len().eq(0).any():
        raise ValueError("Há nomes de clube vazios.")
    if (df["games"] <= 0).any():
        raise ValueError("Jogos disputados inválidos.")

    duplicates = df.duplicated(subset=["season", "team_name"], keep=False)
    if duplicates.any():
        raise ValueError(
            "Clubes duplicados na mesma temporada:\n"
            + df.loc[duplicates, ["season", "team_name"]].to_string(index=False)
        )

    games_bad = df["victories"] + df["draws"] + df["losses"] != df["games"]
    if games_bad.any():
        raise ValueError(
            "Vitórias + empates + derrotas não fecham com jogos:\n"
            + df.loc[games_bad, [
                "season", "team_name", "games", "victories", "draws", "losses"
            ]].to_string(index=False)
        )

    goals_bad = df["goals_scored"] - df["goals_against"] != df["goals_difference"]
    if goals_bad.any():
        raise ValueError(
            "Saldo de gols ainda inconsistente:\n"
            + df.loc[goals_bad, [
                "season", "team_name", "goals_scored",
                "goals_against", "goals_difference",
            ]].to_string(index=False)
        )

    actual = {
        (int(row.season), str(row.team_name)): int(row.points_adjustment)
        for row in df.itertuples(index=False)
        if int(row.points_adjustment) != 0
    }
    unexpected = {
        key: value for key, value in actual.items()
        if EXPECTED_POINTS_ADJUSTMENTS.get(key) != value
    }
    missing_expected = {
        key: value for key, value in EXPECTED_POINTS_ADJUSTMENTS.items()
        if actual.get(key) != value
    }
    if unexpected or missing_expected:
        raise ValueError(
            "Ajustes de pontuação não conferem com os casos reconhecidos.\n"
            f"Inesperados: {unexpected}\nEsperados ausentes/divergentes: {missing_expected}"
        )

    print("\n=== VALIDAÇÃO HISTÓRICA CONCLUÍDA ===")
    print(f"Registros: {len(df)}")
    print(f"Temporadas: {df['season'].nunique()}")
    print(f"Correções de gols aplicadas: {len(HISTORICAL_CORRECTIONS)}")
    print(f"Ajustes oficiais de pontuação reconhecidos: {len(actual)}")
    print("\nClubes por temporada:")
    print(df.groupby("season")["team_name"].nunique().to_string())


def upload_historical(client: bigquery.Client, df: pd.DataFrame) -> None:
    destination = table_id(DESTINATION)
    job_config = bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE")
    client.load_table_from_dataframe(df, destination, job_config=job_config).result()
    print(f"\nOK: {destination}")
    print(f"Linhas carregadas: {len(df)}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--file", type=Path, default=DEFAULT_CSV)
    parser.add_argument("--upload", action="store_true", help="Envia ao BigQuery.")
    args = parser.parse_args()

    df = read_historical_csv(args.file)
    df = apply_historical_corrections(df)
    validate_historical(df)

    if args.upload:
        upload_historical(get_bq_client(), df)
    else:
        print("\nModo validação: nenhum dado foi enviado ao BigQuery.")


if __name__ == "__main__":
    main()
