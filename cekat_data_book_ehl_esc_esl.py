from pathlib import Path

import pandas as pd
import google.auth
import gspread
from google.cloud import bigquery
from google.auth import default

# ---------------------------
# CONFIGURATION
# ---------------------------

PROJECT_ID = "euromedica-495509"

SPREADSHEET_ID = "1COMmlD-IUsXsFZD3qXi2g8zGbXEvpSq48P_MANOGWzs"
WORKSHEET_NAME = "cekat_data_book"

OUTPUT_TABLE = "euromedica-495509.database.cekat_data_book_ehl_esc_esl"

SERVICE_ACCOUNT_FILE = "service-account.json"

# ---------------------------
# BIGQUERY
# ---------------------------

bq = bigquery.Client(project=PROJECT_ID)

sql_file = Path("sql/cekat_data_book_ehl_esc_esl.sql")

query = sql_file.read_text(encoding="utf-8")

print("Running SQL...")

df = bq.query(query).to_dataframe()

print(f"{len(df)} rows loaded.")

# ---------------------------
# GOOGLE SHEETS
# ---------------------------

creds, _ = default(
    scopes=[
        "https://www.googleapis.com/auth/spreadsheets",
        "https://www.googleapis.com/auth/drive",
    ]
)

gc = gspread.authorize(creds)

spreadsheet = gc.open_by_key(SPREADSHEET_ID)

worksheet = spreadsheet.worksheet(WORKSHEET_NAME)

print("Clearing worksheet...")

worksheet.clear()

print("Uploading data...")

# Convert any datetime columns to strings
for col in df.columns:
    if pd.api.types.is_datetime64_any_dtype(df[col]):
        df[col] = df[col].dt.strftime("%Y-%m-%d %H:%M:%S")


# Convert every column to string first
df = df.astype(str)

# Replace the string representations of missing values
df = df.replace(
    {
        "None": "",
        "nan": "",
        "NaT": "",
        "<NA>": "",
    }
)

df = df.fillna("")

df["created_at"] = pd.to_datetime(df["created_at"], errors="coerce").dt.strftime("%Y-%m-%d")
df["collection"] = pd.to_numeric(df["collection"], errors="coerce")

values = [df.columns.tolist()] + df.values.tolist()

worksheet.update(
    values,
    "A1",
    value_input_option="RAW"
)

print("Finished.")
