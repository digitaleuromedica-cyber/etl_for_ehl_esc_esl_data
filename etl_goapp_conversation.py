import os
import time
import requests
import pandas as pd
from datetime import datetime, timedelta, timezone
from google.cloud import bigquery

# =========================
# 1. KONFIGURASI
# =========================

API_KEY = os.getenv("GOAPP_API_KEY")
BASE_URL = "https://api.goapp.co.id"
STAGING_TABLE_ID = "euromedica-495509.raw.staging_goapp_conversation"
TABLE_ID = "euromedica-495509.raw.goapp_conversation"

HEADERS = {
    "accept": "application/json",
    "Authorization": f"Bearer {API_KEY}"
}

# =========================
# 2. FUNCTIONS
# =========================

def extract_and_clean_goapp(start_date, end_date):
    all_records = []
    execution_date = datetime.now(timezone.utc).strftime('%Y%m%d')
    
    url = f"{BASE_URL}/v2/server/conversation/conversation/updates"
    params = {
        "created_at": start_date
    }
    
    print("==================================================")
    print(f"🔄 Memulai penarikan data dari {start_date} s.d {end_date}")
    print("==================================================")
    
    while True:
        response = requests.get(
            url,
            headers=HEADERS,
            params=params
        )
    
        result = response.json()
    
        records = result.get("data", response.json()).get("records")
        all_records.extend(records)
    
        print(f"Retrieved {len(records)} records")
    
        cursor = result.get("data", response.json()).get("next_cursor")
    
        if not cursor:
            break
    
        params["cursor"] = cursor
    
    df = pd.DataFrame(all_records)
    
    print(f"Total records sebelum filter: {len(df)}")
    
    if 'created_at' in df.columns:
        df['created_at_temp'] = pd.to_datetime(df['created_at'], utc=True)
        df['created_at_date'] = df['created_at_temp'].dt.strftime('%Y-%m-%d')
        
        df = df[(df['created_at_date'] >= start_date) & (df['created_at_date'] <= end_date)]
        
        df = df.drop(columns=['created_at_temp', 'created_at_date'])
        
        print(f"Total records dalam rentang {start_date} - {end_date}: {len(df)}")
    
    if df.empty:
        print(f"❌ Tidak ada data dalam rentang {start_date} s.d {end_date}")
        return None
    
    if "id" in df.columns:
        before_dedup = len(df)
        df = df.drop_duplicates(subset=["id"])
        print(f"Deduplikasi: {before_dedup} → {len(df)} rows (removed {before_dedup - len(df)} duplicates)")
    else:
        print("⚠️ Warning: Kolom 'id' tidak ditemukan, skip deduplikasi")
    
    print("\n==================================================")
    print("📊 PROSES TRANSFORMASI DATA")
    print("==================================================")
    
    # function to extract contact info
    def extract_contact(parties):
        if isinstance(parties, list):
            for p in parties:
                contact = p.get("contact")
                if contact:  # skip None
                    return pd.Series({
                        "full_name": contact.get("full_name"),
                        "mobile_no": contact.get("mobile_no")
                    })
    
        return pd.Series({
            "full_name": None,
            "mobile_no": None
        })
    
    df[["full_name", "mobile_no"]] = df["parties"].apply(extract_contact)
    
    df["operator_name"] = df["operator"].apply(lambda x: x.get("name") if isinstance(x, dict) else None)
    df['body'] = df['referral'].apply(lambda x: x.get('body') if isinstance(x, dict) else None)
    df['utm_medium'] = df['referral'].apply(lambda x: x.get('utm_medium') if isinstance(x, dict) else None)
    df['utm_source'] = df['referral'].apply(lambda x: x.get('utm_source') if isinstance(x, dict) else None)
    df['utm_campaign'] = df['referral'].apply(lambda x: x.get('utm_campaign') if isinstance(x, dict) else None)
    df['channel_name'] = df['channel'].apply(lambda x: x.get('name') if isinstance(x, dict) else None)
    df['clinic_name'] = df['report_data'].apply(lambda x: x.get('clinic_name', [{}])[0].get('name')if isinstance(x, dict) and x.get('clinic_name')else None)

    df = df.drop(columns=['conversation_fields','report_data','queue','operator','assigned_to','initiated_by','parties','referral','channel'])

    
    file_path = f"goapp_conversation_{execution_date}.parquet"
    df.to_parquet(file_path, index=False)
    
    print(f"✅ Cleaned data saved: {len(df)} rows")
    return file_path

def load_to_staging(file_path, client):
    if not file_path or not os.path.exists(file_path):
        print("❌ File parquet tidak ditemukan.")
        return False

    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )

    with open(file_path, "rb") as source_file:
        job = client.load_table_from_file(source_file, STAGING_TABLE_ID, job_config=job_config)
    
    job.result()
    print(f"🚀 Data loaded to Staging ({STAGING_TABLE_ID}): {job.output_rows} rows")
    return True

def upsert_to_production(client):
    query = f"""
        DELETE FROM `{TABLE_ID}`
        WHERE id IN (SELECT id FROM `{STAGING_TABLE_ID}`);

        INSERT INTO `{TABLE_ID}`
        SELECT * FROM `{STAGING_TABLE_ID}`;
    """
    
    print(f"⏳ Menjalankan SQL UPSERT ke production table {TABLE_ID}...")
    query_job = client.query(query)
    query_job.result()
    print("🎉 Data berhasil di-UPSERT ke production table!")

def cleanup_staging(client):
    try:
        query = f"TRUNCATE TABLE `{STAGING_TABLE_ID}`"
        client.query(query).result()
        print(f"🗑️ Staging table {STAGING_TABLE_ID} berhasil dikosongkan")
    except Exception as e:
        print(f"⚠️ Warning: Gagal cleanup staging: {e}")

# =========================
# 3. MAIN EXECUTION
# =========================
if __name__ == "__main__":
    client = bigquery.Client()
    
    today_dt = datetime.now(timezone.utc)
    end_date = today_dt.strftime('%Y-%m-%d')
    start_date = (today_dt - timedelta(days=30)).strftime('%Y-%m-%d')
    
    saved_file = extract_and_clean_goapp(start_date, end_date)
    
    if saved_file:
        if load_to_staging(saved_file, client):
            time.sleep(1)
            upsert_to_production(client)
            
            cleanup_staging(client)
