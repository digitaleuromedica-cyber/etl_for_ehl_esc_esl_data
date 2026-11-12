import os
import time
from datetime import datetime, timezone

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pymysql
from google.cloud import bigquery

MYSQL_HOST = os.getenv("MYSQL_HOST", "100.87.194.79")
MYSQL_PORT = int(os.getenv("MYSQL_PORT", "3306"))
MYSQL_USER = os.environ["MYSQL_USER"]
MYSQL_PASSWORD = os.environ["MYSQL_PASSWORD"]
MYSQL_DATABASE = os.environ["MYSQL_DATABASE"]

SOURCE_TABLE = "tabCustomer History Category"
STAGING_TABLE_ID = "euromedica-495509.database.staging_customer_history_category"
TABLE_ID = "euromedica-495509.database.customer_history_category"
SOURCE_TIMEZONE = "Asia/Jakarta"
BATCH_SIZE = int(os.getenv("EXTRACT_BATCH_SIZE", "5000"))
TABLE_EXPIRATION = "2099-01-01 00:00:00+00"

SOURCE_COLUMNS = [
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
    "status",
    "status_date",
    "status_territory",
    "status_more_info",
]

DATETIME_COLUMNS = ["creation", "modified"]

ARROW_SCHEMA = pa.schema([
    pa.field("name", pa.string()),
    pa.field("creation", pa.timestamp("us", tz="UTC")),
    pa.field("modified", pa.timestamp("us", tz="UTC")),
    pa.field("modified_by", pa.string()),
    pa.field("owner", pa.string()),
    pa.field("docstatus", pa.int64()),
    pa.field("parent", pa.string()),
    pa.field("parentfield", pa.string()),
    pa.field("parenttype", pa.string()),
    pa.field("idx", pa.int64()),
    pa.field("status", pa.string()),
    pa.field("status_date", pa.date32()),
    pa.field("status_territory", pa.string()),
    pa.field("status_more_info", pa.string()),
    pa.field("brand", pa.string()),
    pa.field("customer_name", pa.string()),
    pa.field("contact_no", pa.string()),
])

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
    bigquery.SchemaField("status", "STRING"),
    bigquery.SchemaField("status_date", "DATE"),
    bigquery.SchemaField("status_territory", "STRING"),
    bigquery.SchemaField("status_more_info", "STRING"),
    bigquery.SchemaField("brand", "STRING"),
    bigquery.SchemaField("customer_name", "STRING"),
    bigquery.SchemaField("contact_no", "STRING"),
]


def extract_latest_per_parent_brand():
    select_columns = ", ".join(f"h.`{column}`" for column in SOURCE_COLUMNS)
    brand_expression = """
            CASE
                WHEN LOWER(h.status_territory) LIKE '%sempvrna%' THEN 'Sempvrna'
                WHEN LOWER(h.status_territory) LIKE '%skin+%' THEN 'SKIN+'
                WHEN LOWER(h.status_territory) LIKE '%slim+%' THEN 'SLIM+'
                WHEN LOWER(h.status_territory) LIKE '%esc%' THEN 'ESC'
                WHEN LOWER(h.status_territory) LIKE '%esl%' THEN 'ESL'
                WHEN LOWER(h.status_territory) LIKE '%ehl%' THEN 'EHL'
                ELSE NULL
            END
    """
    query = f"""
        SELECT
            {select_columns},
            {brand_expression} AS brand,
            c.customer_name,
            c.contact_no
        FROM `{SOURCE_TABLE}` h
        JOIN (
            SELECT parent,
                   {brand_expression} AS brand,
                   MAX(idx) AS max_idx
            FROM `{SOURCE_TABLE}` h
            GROUP BY parent, brand
        ) m
            ON h.parent = m.parent
           AND h.idx = m.max_idx
           AND ({brand_expression}) <=> m.brand
        JOIN `tabClient Category Data` ccd
            ON ccd.name = h.parent
        JOIN `tabCustomer` c
            ON c.name = ccd.customer
        WHERE c.disabled = 0
        ORDER BY h.status_date ASC, h.idx ASC
    """

    connection = pymysql.connect(
        host=MYSQL_HOST,
        port=MYSQL_PORT,
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
        database=MYSQL_DATABASE,
        connect_timeout=15,
        read_timeout=1800,
        charset="utf8mb4",
        cursorclass=pymysql.cursors.SSCursor,
    )

    execution_date = datetime.now(timezone.utc).strftime("%Y%m%d")
    file_path = f"customer_history_category_{execution_date}.parquet"
    writer = pq.ParquetWriter(file_path, ARROW_SCHEMA, compression="snappy")
    total_rows = 0

    try:
        print(f"Menarik latest status per parent + brand dari {MYSQL_DATABASE}.{SOURCE_TABLE}")
        with connection.cursor() as cursor:
            cursor.execute(query)
            column_names = [description[0] for description in cursor.description]

            while True:
                rows = cursor.fetchmany(BATCH_SIZE)
                if not rows:
                    break

                df = pd.DataFrame(rows, columns=column_names)

                for column in DATETIME_COLUMNS:
                    df[column] = (
                        pd.to_datetime(df[column], errors="coerce")
                        .dt.tz_localize(SOURCE_TIMEZONE)
                        .dt.tz_convert("UTC")
                    )

                table = pa.Table.from_pandas(
                    df,
                    schema=ARROW_SCHEMA,
                    preserve_index=False,
                )
                writer.write_table(table)
                total_rows += len(df)
                print(f"Extracted {total_rows} rows")
    finally:
        connection.close()
        writer.close()

    if total_rows == 0:
        raise ValueError(f"Tidak ada data pada tabel {SOURCE_TABLE}")

    print(f"Parquet saved: {file_path} ({total_rows} rows)")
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


def replace_production(client):
    query = f"""
        CREATE OR REPLACE TABLE `{TABLE_ID}`
        AS SELECT * FROM `{STAGING_TABLE_ID}`
    """

    print(f"Mengganti seluruh data di {TABLE_ID}")
    client.query(query).result()
    print("Production table berhasil diganti dengan data terbaru")


def cleanup_staging(client):
    try:
        client.query(f"TRUNCATE TABLE `{STAGING_TABLE_ID}`").result()
        print(f"Staging table {STAGING_TABLE_ID} berhasil dikosongkan")
    except Exception as exc:
        print(f"Warning: gagal cleanup staging: {exc}")


def main():
    client = bigquery.Client()
    saved_file = extract_latest_per_parent_brand()

    if load_to_staging(saved_file, client):
        time.sleep(1)
        replace_production(client)
        cleanup_staging(client)


if __name__ == "__main__":
    main()
