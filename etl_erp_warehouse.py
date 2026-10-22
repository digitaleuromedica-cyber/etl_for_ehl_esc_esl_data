import os
import time
from datetime import datetime, timezone

import pandas as pd
import pymysql
from google.cloud import bigquery

MYSQL_HOST = os.getenv("MYSQL_HOST", "100.87.194.79")
MYSQL_PORT = int(os.getenv("MYSQL_PORT", "3306"))
MYSQL_USER = os.environ["MYSQL_USER"]
MYSQL_PASSWORD = os.environ["MYSQL_PASSWORD"]
MYSQL_DATABASE = os.environ["MYSQL_DATABASE"]

SOURCE_TABLE = "tabWarehouse"
STAGING_TABLE_ID = "euromedica-495509.raw.staging_erp_warehouse"
TABLE_ID = "euromedica-495509.raw.erp_warehouse"
SOURCE_TIMEZONE = "Asia/Jakarta"

COLUMNS = [
    "name",
    "creation",
    "modified",
    "modified_by",
    "owner",
    "docstatus",
    "parent",
    "parentfield",
    "parenttype",
    "idx",
    "warehouse_name",
    "is_group",
    "company",
    "disabled",
    "account",
    "warehouse_type",
    "email_id",
    "phone_no",
    "mobile_no",
    "address_line_1",
    "address_line_2",
    "city",
    "state",
    "pin",
    "parent_warehouse",
    "lft",
    "rgt",
    "old_parent",
    "_user_tags",
    "_comments",
    "_assign",
    "_liked_by",
]

DATETIME_COLUMNS = ["creation", "modified"]

BQ_SCHEMA = [
    bigquery.SchemaField("name", "STRING"),
    bigquery.SchemaField("creation", "TIMESTAMP"),
    bigquery.SchemaField("modified", "TIMESTAMP"),
    bigquery.SchemaField("modified_by", "STRING"),
    bigquery.SchemaField("owner", "STRING"),
    bigquery.SchemaField("docstatus", "INT64"),
    bigquery.SchemaField("parent", "STRING"),
    bigquery.SchemaField("parentfield", "STRING"),
    bigquery.SchemaField("parenttype", "STRING"),
    bigquery.SchemaField("idx", "INT64"),
    bigquery.SchemaField("warehouse_name", "STRING"),
    bigquery.SchemaField("is_group", "INT64"),
    bigquery.SchemaField("company", "STRING"),
    bigquery.SchemaField("disabled", "INT64"),
    bigquery.SchemaField("account", "STRING"),
    bigquery.SchemaField("warehouse_type", "STRING"),
    bigquery.SchemaField("email_id", "STRING"),
    bigquery.SchemaField("phone_no", "STRING"),
    bigquery.SchemaField("mobile_no", "STRING"),
    bigquery.SchemaField("address_line_1", "STRING"),
    bigquery.SchemaField("address_line_2", "STRING"),
    bigquery.SchemaField("city", "STRING"),
    bigquery.SchemaField("state", "STRING"),
    bigquery.SchemaField("pin", "STRING"),
    bigquery.SchemaField("parent_warehouse", "STRING"),
    bigquery.SchemaField("lft", "INT64"),
    bigquery.SchemaField("rgt", "INT64"),
    bigquery.SchemaField("old_parent", "STRING"),
    bigquery.SchemaField("_user_tags", "STRING"),
    bigquery.SchemaField("_comments", "STRING"),
    bigquery.SchemaField("_assign", "STRING"),
    bigquery.SchemaField("_liked_by", "STRING"),
]


def extract_warehouse():
    select_columns = ", ".join(f"`{column}`" for column in COLUMNS)
    query = f"SELECT {select_columns} FROM `{SOURCE_TABLE}`"

    connection = pymysql.connect(
        host=MYSQL_HOST,
        port=MYSQL_PORT,
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
        database=MYSQL_DATABASE,
        connect_timeout=15,
        read_timeout=120,
        charset="utf8mb4",
    )

    try:
        print(f"Menarik data dari {MYSQL_DATABASE}.{SOURCE_TABLE} melalui {MYSQL_HOST}:{MYSQL_PORT}")
        with connection.cursor() as cursor:
            cursor.execute(query)
            rows = cursor.fetchall()
            column_names = [description[0] for description in cursor.description]
        df = pd.DataFrame(rows, columns=column_names)
    finally:
        connection.close()

    for column in DATETIME_COLUMNS:
        df[column] = (
            pd.to_datetime(df[column], errors="coerce")
            .dt.tz_localize(SOURCE_TIMEZONE)
            .dt.tz_convert("UTC")
        )

    before_dedup = len(df)
    df = df.drop_duplicates(subset=["name"])
    print(f"Extracted {before_dedup} rows, deduplicated to {len(df)} rows")

    if df.empty:
        raise ValueError(f"Tidak ada data pada tabel {SOURCE_TABLE}")

    execution_date = datetime.now(timezone.utc).strftime("%Y%m%d")
    file_path = f"erp_warehouse_{execution_date}.parquet"
    df.to_parquet(file_path, index=False)
    print(f"Parquet saved: {file_path}")

    return file_path


def load_to_staging(file_path, client):
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        schema=BQ_SCHEMA,
    )

    with open(file_path, "rb") as source_file:
        job = client.load_table_from_file(source_file, STAGING_TABLE_ID, job_config=job_config)

    job.result()
    print(f"Data loaded to staging ({STAGING_TABLE_ID}): {job.output_rows} rows")
    return True


def upsert_to_production(client):
    columns = ", ".join(f"`{column}`" for column in COLUMNS)
    query = f"""
        DELETE FROM `{TABLE_ID}`
        WHERE name IN (SELECT name FROM `{STAGING_TABLE_ID}`);

        INSERT INTO `{TABLE_ID}` ({columns})
        SELECT {columns} FROM `{STAGING_TABLE_ID}`;
    """

    print(f"Menjalankan UPSERT ke {TABLE_ID}")
    client.query(query).result()
    print("Data berhasil di-UPSERT ke production table")


def cleanup_staging(client):
    try:
        client.query(f"TRUNCATE TABLE `{STAGING_TABLE_ID}`").result()
        print(f"Staging table {STAGING_TABLE_ID} berhasil dikosongkan")
    except Exception as exc:
        print(f"Warning: gagal cleanup staging: {exc}")


def main():
    client = bigquery.Client()
    saved_file = extract_warehouse()

    if load_to_staging(saved_file, client):
        time.sleep(1)
        upsert_to_production(client)
        cleanup_staging(client)


if __name__ == "__main__":
    main()
