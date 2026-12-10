
from google.cloud import bigquery

PROJECT = "brasileirao-bi-analytics"
SOURCE = "brasileirao_bi"
TARGET = "brasileirao_bi_hml"
LOCATION = "southamerica-east1"


def main():
    client = bigquery.Client(
        project=PROJECT,
        location=LOCATION,
    )

    source_dataset = f"{PROJECT}.{SOURCE}"
    target_dataset = f"{PROJECT}.{TARGET}"

    # Confirma que a homologação existe
    client.get_dataset(target_dataset)

    tables = list(
        client.list_tables(source_dataset)
    )

    base_tables = [
        t for t in tables
        if t.table_type == "TABLE"
    ]

    print(f"Tabelas físicas encontradas: {len(base_tables)}")

    for t in base_tables:
        source_id = f"{source_dataset}.{t.table_id}"
        target_id = f"{target_dataset}.{t.table_id}"

        # Nunca sobrescreve uma tabela já existente em HML
        try:
            client.get_table(target_id)
            print(f"[SKIP] Já existe: {target_id}")
            continue
        except Exception as exc:
            from google.api_core.exceptions import NotFound
            if not isinstance(exc, NotFound):
                raise

        job = client.copy_table(
            source_id,
            target_id,
            job_config=bigquery.CopyJobConfig(
                write_disposition="WRITE_EMPTY"
            ),
            location=LOCATION,
        )
        job.result()

        print(f"[COPY] {t.table_id}")

    print("\nCópia física para HML concluída.")


if __name__ == "__main__":
    main()
