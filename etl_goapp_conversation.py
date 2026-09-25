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
TABLE_ID = "euromedica-495509.raw.goapp_conversation"

HEADERS = {
    "accept": "application/json",
    "Authorization": f"Bearer {API_KEY}"
}

url = f"{BASE_URL}/v2/server/conversation/conversation/updates"

params = {
    "created_at": "2026-06-01"
}

response = requests.get(
    url,
    headers=HEADERS,
    params=params
)

# =========================
# 2. FUNCTIONS
# =========================

def extract_and_clean_goapp():
  
    all_records = []
    execution_date = datetime.now(timezone.utc).strftime('%Y%m%d')
    
    while True:
        response = requests.get(
            url,
            headers=HEADERS,
            params=params
        )
        # response.raise_for_status()
    
        result = response.json()
    
        # Add records from this page
        records = result.get("data", response.json()).get("records")
        all_records.extend(records)
    
        print(f"Retrieved {len(records)} records")
    
        # Get next cursor
        cursor = result.get("data", response.json()).get("next_cursor")
    
        # Stop if there are no more pages
        if not cursor:
            break
    
        # Use the cursor for the next request
        params["cursor"] = cursor
    
    # Convert all records to a DataFrame
    df = pd.DataFrame(all_records)
    
    print(f"Total records: {len(df)}")
    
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

def load_to_bq(file_path, client):
    if not file_path or not os.path.exists(file_path):
        print("❌ File parquet tidak ditemukan.")
        return

    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )

    with open(file_path, "rb") as source_file:
        job = client.load_table_from_file(source_file, TABLE_ID, job_config=job_config)
    
    job.result()
    print(f"🚀 Data Goapp Loaded to BQ: {job.output_rows} rows")

# =========================
# 3. MAIN EXECUTION
# =========================
if __name__ == "__main__":
    client = bigquery.Client()
    
    saved_file = extract_and_clean_goapp()
    if saved_file:
        load_to_bq(saved_file, client)
