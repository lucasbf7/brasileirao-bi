import json
from pathlib import Path
from typing import Any, Dict, List
from google.api_core.exceptions import NotFound
from uuid import uuid4

import pandas as pd
from google.cloud import bigquery

from brasileirao_bi.bq.client import get_bq_client, table_id
from brasileirao_bi.config.seasons import CLOSED_SEASONS

RAW_DIR = Path("data/raw")
from brasileirao_bi.config.seasons import (
    COMPETITION,
    get_extract_seasons,
)

DEFAULT_COMPETITION = COMPETITION


def load_replace(client: bigquery.Client, df: pd.DataFrame, full_table_id: str) -> None:
    if df.empty:
        return
    job_config = bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE")
    job = client.load_table_from_dataframe(df, full_table_id, job_config=job_config)
    job.result()


def to_match_date(utc_date_series: pd.Series) -> pd.Series:
    return pd.to_datetime(utc_date_series, utc=True).dt.date


def _load_json(path: Path) -> Dict[str, Any]:
    with path.open("r", encoding="utf-8") as f:
        return json.load(f)


def _ensure_table(
    client: bigquery.Client,
    full_table_id: str,
    schema: list[bigquery.SchemaField],
) -> None:
    # Tipos equivalentes no BigQuery
    type_aliases = {
        "INT64": "INTEGER",
        "INTEGER": "INTEGER",
        "FLOAT64": "FLOAT",
        "FLOAT": "FLOAT",
        "BOOL": "BOOLEAN",
        "BOOLEAN": "BOOLEAN",
    }

    def normalize_type(field_type: str) -> str:
        field_type = field_type.upper()
        return type_aliases.get(field_type, field_type)

    try:
        existing = client.get_table(full_table_id)

    except NotFound:
        client.create_table(
            bigquery.Table(full_table_id, schema=schema),
            exists_ok=True,
        )
        print(f"[CREATE] Tabela criada: {full_table_id}")
        return

    existing_fields = sorted(
        (
            field.name,
            normalize_type(field.field_type),
            field.mode,
        )
        for field in existing.schema
    )

    desired_fields = sorted(
        (
            field.name,
            normalize_type(field.field_type),
            field.mode,
        )
        for field in schema
    )

    if existing_fields != desired_fields:
        raise RuntimeError(
            f"Schema incompatível em {full_table_id}.\n"
            f"Existente: {existing_fields}\n"
            f"Esperado: {desired_fields}\n"
            "Carga interrompida. Nenhuma tabela será excluída."
        )

    print(f"[OK] Schema validado: {full_table_id}")


def _teams_rows(teams_payload: Dict[str, Any], season: int) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    for t in teams_payload.get("teams", []) or []:
        rows.append(
            {
                "team_id": t.get("id"),
                "season": season,
                "team_name": t.get("name"),
                "team_short_name": t.get("shortName"),
                "team_abbr": t.get("tla"),
            }
        )
    return rows


def _matches_rows(matches_payload: Dict[str, Any], season: int) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    for m in matches_payload.get("matches", []) or []:
        home = m.get("homeTeam") or {}
        away = m.get("awayTeam") or {}
        ft = (m.get("score") or {}).get("fullTime") or {}
        rows.append(
            {
                "match_id": m.get("id"),
                "season": season,
                "matchday": m.get("matchday"),
                "utc_date": m.get("utcDate"),
                "status": m.get("status"),
                "home_team_id": home.get("id"),
                "away_team_id": away.get("id"),
                "goals_home": ft.get("home"),
                "goals_away": ft.get("away"),
            }
        )
    return rows


def load_raw_tables(
    seasons: list[int] | None = None,
    competition: str = DEFAULT_COMPETITION,
) -> None:
    """
    Lê os JSONs em data/raw e carrega:
      - raw_teams   (teams do campeonato por temporada)
      - raw_matches (todas as partidas do campeonato por temporada)
    """
    if seasons is None:
        seasons = get_extract_seasons()

    closed_requested = sorted(set(seasons) & set(CLOSED_SEASONS))
    active_seasons = [season for season in seasons if season not in CLOSED_SEASONS]

    if closed_requested:
        print(f"[PROTEGIDO] Temporadas encerradas ignoradas: " f"{closed_requested}")

    if not active_seasons:
        print(
            "[SKIP] Nenhuma temporada aberta para carga. "
            "As tabelas RAW permanecerão inalteradas."
        )
        return

    seasons = active_seasons

    client = get_bq_client()

    team_rows: List[Dict[str, Any]] = []
    match_rows: List[Dict[str, Any]] = []

    for season in seasons:
        teams_path = RAW_DIR / f"teams_{competition}_{season}.json"
        matches_path = RAW_DIR / f"matches_{competition}_{season}.json"

        if not teams_path.exists():
            print(f"[SKIP] {teams_path} não existe.")
        else:
            teams_data = _load_json(teams_path)
            team_rows.extend(_teams_rows(teams_data, season))

        if not matches_path.exists():
            raise FileNotFoundError(
                f"Arquivo obrigatório de partidas ausente: {matches_path}"
            )
        else:
            matches_data = _load_json(matches_path)
            match_rows.extend(_matches_rows(matches_data, season))

    df_teams = pd.DataFrame(team_rows)
    df_matches = pd.DataFrame(match_rows)

    if df_teams.empty and df_matches.empty:
        print("Nada para carregar (raw_teams e raw_matches vazios).")
        return

    # Tipos coerentes
    if not df_teams.empty:
        df_teams["team_id"] = pd.to_numeric(
            df_teams["team_id"], errors="coerce"
        ).astype("Int64")
        df_teams["season"] = pd.to_numeric(df_teams["season"], errors="coerce").astype(
            "Int64"
        )
        df_teams["team_name"] = df_teams["team_name"].astype("string")
        df_teams["team_short_name"] = df_teams["team_short_name"].astype("string")
        df_teams["team_abbr"] = df_teams["team_abbr"].astype("string")

        # Dedup por team_id (mantém o primeiro não-nulo; evita duplicar entre seasons)
        df_teams = (
            df_teams.sort_values(["team_id", "season"])
            .drop_duplicates(subset=["team_id"], keep="last")
            .reset_index(drop=True)
        )

    if not df_matches.empty:
        df_matches["utc_date"] = pd.to_datetime(
            df_matches["utc_date"], utc=True, errors="coerce"
        )
        df_matches["match_date"] = to_match_date(df_matches["utc_date"])
        df_matches["match_id"] = pd.to_numeric(
            df_matches["match_id"], errors="coerce"
        ).astype("Int64")
        df_matches["season"] = pd.to_numeric(
            df_matches["season"], errors="coerce"
        ).astype("Int64")
        df_matches["matchday"] = pd.to_numeric(
            df_matches["matchday"], errors="coerce"
        ).astype("Int64")
        df_matches["home_team_id"] = pd.to_numeric(
            df_matches["home_team_id"], errors="coerce"
        ).astype("Int64")
        df_matches["away_team_id"] = pd.to_numeric(
            df_matches["away_team_id"], errors="coerce"
        ).astype("Int64")
        df_matches["goals_home"] = pd.to_numeric(
            df_matches["goals_home"], errors="coerce"
        ).astype("Int64")
        df_matches["goals_away"] = pd.to_numeric(
            df_matches["goals_away"], errors="coerce"
        ).astype("Int64")
        df_matches["status"] = df_matches["status"].astype("string")

    # --- schemas ---
    teams_schema = [
        bigquery.SchemaField("team_id", "INT64"),
        bigquery.SchemaField("season", "INT64"),
        bigquery.SchemaField("team_name", "STRING"),
        bigquery.SchemaField("team_short_name", "STRING"),
        bigquery.SchemaField("team_abbr", "STRING"),
    ]

    matches_schema = [
        bigquery.SchemaField("match_id", "INT64"),
        bigquery.SchemaField("season", "INT64"),
        bigquery.SchemaField("matchday", "INT64"),
        bigquery.SchemaField("utc_date", "TIMESTAMP"),
        bigquery.SchemaField("match_date", "DATE"),
        bigquery.SchemaField("status", "STRING"),
        bigquery.SchemaField("home_team_id", "INT64"),
        bigquery.SchemaField("away_team_id", "INT64"),
        bigquery.SchemaField("goals_home", "INT64"),
        bigquery.SchemaField("goals_away", "INT64"),
    ]

    t_teams = table_id("raw_teams")
    t_matches = table_id("raw_matches")

    _ensure_table(client, t_teams, teams_schema)
    _ensure_table(client, t_matches, matches_schema)

    print("\n=== Criando camada RAW ===\n")

    if not df_teams.empty:
        load_upsert(
            client=client,
            df=df_teams,
            full_table_id=t_teams,
            schema=teams_schema,
            key_columns=["team_id"],
            prevent_older_seasons=True,
        )

    if not df_matches.empty:
        load_upsert(
            client=client,
            df=df_matches,
            full_table_id=t_matches,
            schema=matches_schema,
            key_columns=["match_id"],
        )

    print("\n✅ Camada raw criada com sucesso\n")


def load_upsert(
    client: bigquery.Client,
    df: pd.DataFrame,
    full_table_id: str,
    schema: list[bigquery.SchemaField],
    key_columns: list[str],
    prevent_older_seasons: bool = False,
) -> None:
    if df.empty:
        print(f"[SKIP] Sem registros: {full_table_id}")
        return

    if "season" in df.columns:
        closed_rows = df[df["season"].isin(CLOSED_SEASONS)]

        if not closed_rows.empty:
            raise ValueError(
                "Carga bloqueada: tentativa de modificar "
                "temporadas encerradas: "
                f"{sorted(closed_rows['season'].unique().tolist())}"
            )

    if df.duplicated(subset=key_columns).any():
        raise ValueError(
            f"Chaves duplicadas na carga de {full_table_id}: " f"{key_columns}"
        )

    if df[key_columns].isna().any().any():
        raise ValueError(f"Chaves nulas na carga de {full_table_id}")

    columns = [field.name for field in schema]

    staging_table = table_id(f"_stg_{full_table_id.split('.')[-1]}_{uuid4().hex[:12]}")

    job_config = bigquery.LoadJobConfig(
        schema=schema,
        write_disposition="WRITE_TRUNCATE",
    )

    try:
        job = client.load_table_from_dataframe(
            df[columns],
            staging_table,
            job_config=job_config,
        )
        job.result()

        join_condition = " AND ".join(f"T.{col} = S.{col}" for col in key_columns)

        update_columns = [col for col in columns if col not in key_columns]

        update_set = ",\n            ".join(
            f"{col} = S.{col}" for col in update_columns
        )

        insert_columns = ", ".join(columns)
        insert_values = ", ".join(f"S.{col}" for col in columns)

        matched_condition = "AND S.season >= T.season" if prevent_older_seasons else ""

        query = f"""
        MERGE `{full_table_id}` T
        USING `{staging_table}` S
        ON {join_condition}

        WHEN MATCHED {matched_condition} THEN
          UPDATE SET
            {update_set}

        WHEN NOT MATCHED THEN
          INSERT ({insert_columns})
          VALUES ({insert_values})
        """

        if full_table_id.endswith(".raw_matches"):
            validation_query = f"""
            SELECT COUNT(*) AS regressions
            FROM `{full_table_id}` T
            INNER JOIN `{staging_table}` S
              ON T.match_id = S.match_id
            WHERE T.status = 'FINISHED'
              AND S.status != 'FINISHED'
            """

            regressions = list(client.query(validation_query).result())[0].regressions

            if regressions > 0:
                raise RuntimeError(
                    f"Carga bloqueada: {regressions} partidas "
                    "finalizadas seriam substituídas por "
                    "registros não finalizados."
                )

        client.query(query).result()

        print(f"OK: {full_table_id} | " f"registros processados={len(df)}")

    finally:
        client.delete_table(
            staging_table,
            not_found_ok=True,
        )
