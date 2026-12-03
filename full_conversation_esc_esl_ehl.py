
import json
import os
import time
import uuid
from datetime import datetime, timedelta, timezone

import pandas as pd
import requests
from google.cloud import bigquery


# =====================================================
# 1. KONFIGURASI
# =====================================================

URL = "https://api.cekat.ai/api/messages"

API_KEY = os.getenv("CEKAT_API_KEY")

if not API_KEY:
    raise ValueError("Environment variable CEKAT_API_KEY belum tersedia.")

HEADERS = {
    "Authorization": f"Bearer {API_KEY}"
}

# Rentang tanggal pengambilan data.
# Default: menarik data HARI KEMARIN (zona WIB) setiap kali dijalankan,
# sehingga cocok untuk dijalankan harian secara otomatis.
# Dapat dioverride manual lewat environment variable untuk rerun historis,
# contoh: CEKAT_START_DATE=2026-10-01 CEKAT_END_DATE=2026-10-07
WIB = timezone(timedelta(hours=7))

LOOKBACK_DAYS = int(os.getenv("CEKAT_LOOKBACK_DAYS", "1"))

# END_DATE = os.getenv("CEKAT_END_DATE")
# START_DATE = os.getenv("CEKAT_START_DATE")

END_DATE = os.getenv("CEKAT_END_DATE", "2026-05-03")
START_DATE = os.getenv("CEKAT_START_DATE", "2026-05-01")

if not END_DATE:
    END_DATE = (
        datetime.now(WIB).date() - timedelta(days=1)
    ).isoformat()

if not START_DATE:
    START_DATE = (
        datetime.fromisoformat(END_DATE).date()
        - timedelta(days=LOOKBACK_DAYS - 1)
    ).isoformat()

LIMIT_PER_PAGE = 300

PROD_TABLE_ID = (
    "euromedica-495509.database.full_conversation_esc_esl_ehl"
)

# Staging table unik untuk setiap eksekusi
STAGING_TABLE_ID = (
    "euromedica-495509.database."
    f"_stg_full_conversation_esc_esl_ehl_{uuid.uuid4().hex[:12]}"
)

COLUMNS = [
    "id",
    "conversation_id",
    "created_at",
    "updated_at",
    "phone_number",
    "chat_credits_used",
    "sent_by_name",
    "sent_by_type",
    "message",
    "status",
    "inbox",
    "ads_data"
]


# =====================================================
# 2. FETCH DATA CEKAT API
# =====================================================

all_messages = []
current_page = 1

print(
    f"📌 Menarik data pesan dari tanggal "
    f"{START_DATE} s/d {END_DATE}..."
)

while True:

    params = {
        "start_date": START_DATE,
        "end_date": END_DATE,
        "page": current_page,
        "limit": LIMIT_PER_PAGE
    }

    try:
        response = requests.get(
            URL,
            headers=HEADERS,
            params=params,
            timeout=30
        )

        response.raise_for_status()

        res_json = response.json()
        items = res_json.get("data", [])

        if not isinstance(items, list):
            raise ValueError(
                "Format response API tidak sesuai: data bukan list."
            )

        if not items:
            print("✅ Semua halaman data berhasil ditarik.")
            break

        for item in items:

            contact_info = item.get("contact")

            if isinstance(contact_info, dict):
                item["phone_number"] = (
                    contact_info.get("phone_number")
                )
            else:
                item["phone_number"] = None

        all_messages.extend(items)

        print(
            f"📄 Page {current_page}: "
            f"Berhasil menarik {len(items)} baris data."
        )

        if len(items) < LIMIT_PER_PAGE:
            print("✅ Halaman terakhir tercapai.")
            break

        current_page += 1

        time.sleep(1.5)

    except Exception as e:
        raise RuntimeError(
            f"Gagal mengambil data pada page {current_page}: {e}. "
            "Proses dihentikan agar data produksi tidak berubah."
        ) from e


# =====================================================
# 3. MEMBUAT DATAFRAME
# =====================================================

if not all_messages:
    print("⚠️ Tidak ada data yang ditemukan. Proses dihentikan.")
    raise SystemExit(0)

df_messages = pd.DataFrame(all_messages)

df_upload = df_messages.reindex(
    columns=COLUMNS
).copy()


# =====================================================
# 4. CONVERT SEMUA KOLOM KE STRING
# =====================================================

def convert_to_string(x):

    if x is None:
        return None

    if isinstance(x, (list, dict)):
        return json.dumps(
            x,
            ensure_ascii=False
        )

    if pd.isna(x):
        return None

    return str(x)


for col in COLUMNS:
    df_upload[col] = df_upload[col].apply(
        convert_to_string
    )


# =====================================================
# 5. VALIDASI DAN DEDUPLIKASI ID
# =====================================================

# Pastikan ID pesan tersedia
if (
    df_upload["id"].isna().any()
    or df_upload["id"].str.strip().eq("").any()
):
    raise ValueError(
        "Terdapat pesan tanpa ID. "
        "Proses dihentikan untuk mencegah duplikasi."
    )

total_before = len(df_upload)

# Gunakan updated_at terbaru jika ID muncul beberapa kali
df_upload["_updated_sort"] = pd.to_datetime(
    df_upload["updated_at"],
    errors="coerce",
    utc=True
)

df_upload = (
    df_upload
    .sort_values(
        "_updated_sort",
        kind="stable",
        na_position="first"
    )
    .drop_duplicates(
        subset=["id"],
        keep="last"
    )
    .drop(columns=["_updated_sort"])
    .reset_index(drop=True)
)

total_after = len(df_upload)

print(f"📊 Total data dari API: {total_before}")
print(f"📊 Total ID unik: {total_after}")
print(f"📊 Duplikat dalam response: {total_before - total_after}")


# =====================================================
# 6. BIGQUERY CLIENT
# =====================================================

client = bigquery.Client()

dataset = client.get_dataset(
    "euromedica-495509.database"
)

location = dataset.location


# =====================================================
# 7. UPLOAD DATA KE STAGING TABLE
# =====================================================

try:

    job_config = bigquery.LoadJobConfig(
        schema=[
            bigquery.SchemaField(col, "STRING")
            for col in COLUMNS
        ],
        write_disposition=(
            bigquery.WriteDisposition.WRITE_TRUNCATE
        )
    )

    print("📤 Upload data ke staging table...")

    load_job = client.load_table_from_dataframe(
        df_upload,
        STAGING_TABLE_ID,
        job_config=job_config,
        location=location
    )

    load_job.result()

    print(
        f"✅ Berhasil upload {load_job.output_rows} "
        "baris ke staging table."
    )


    # =================================================
    # 8. MERGE STAGING KE PRODUCTION
    # =================================================

    update_columns = [
        col for col in COLUMNS
        if col != "id"
    ]

    update_set = ",\n        ".join(
        f"T.`{col}` = S.`{col}`"
        for col in update_columns
    )

    insert_columns = ", ".join(
        f"`{col}`"
        for col in COLUMNS
    )

    insert_values = ", ".join(
        f"S.`{col}`"
        for col in COLUMNS
    )

    merge_query = f"""
    MERGE `{PROD_TABLE_ID}` AS T

    USING `{STAGING_TABLE_ID}` AS S

    ON T.id = S.id

    WHEN MATCHED AND (
        SAFE_CAST(S.updated_at AS TIMESTAMP)
            >= SAFE_CAST(T.updated_at AS TIMESTAMP)

        OR SAFE_CAST(T.updated_at AS TIMESTAMP) IS NULL
    )
    THEN UPDATE SET
        {update_set}

    WHEN NOT MATCHED THEN
        INSERT ({insert_columns})
        VALUES ({insert_values})
    """

    print("🔄 Menjalankan MERGE ke tabel produksi...")

    merge_job = client.query(
        merge_query,
        location=location
    )

    merge_job.result()

    print("✅ MERGE berhasil!")

    print(
        f"📊 Total rows affected: "
        f"{merge_job.num_dml_affected_rows}"
    )


# =====================================================
# 9. ERROR HANDLING
# =====================================================

except Exception as e:

    print(f"❌ Proses BigQuery gagal: {e}")

    raise


# =====================================================
# 10. HAPUS STAGING TABLE
# =====================================================

finally:

    client.delete_table(
        STAGING_TABLE_ID,
        not_found_ok=True
    )

    print("🧹 Staging table berhasil dibersihkan.")


print(
    f"🎉 Sinkronisasi selesai ke tabel {PROD_TABLE_ID}"
)
