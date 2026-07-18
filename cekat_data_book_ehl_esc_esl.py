from pathlib import Path

import gspread
from google.cloud import bigquery
from google.oauth2.service_account import Credentials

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

sql_file = (
    Path(__file__).parent.parent
    / "sql"
    / "cekat_data_book_ehl_esc_esl.sql"
)

query = sql_file.read_text(encoding="utf-8")

print("Running SQL...")
bq.query(query).result()
print("SQL completed.")

print("Loading final table...")

df = bq.query(f"""
SELECT *
FROM `{OUTPUT_TABLE}`
""").to_dataframe()

print(f"{len(df)} rows loaded.")

# ---------------------------
# GOOGLE SHEETS
# ---------------------------

scopes = [
    "https://www.googleapis.com/auth/spreadsheets",
    "https://www.googleapis.com/auth/drive",
]

creds = Credentials.from_service_account_file(
    SERVICE_ACCOUNT_FILE,
    scopes=scopes,
)

gc = gspread.authorize(creds)

spreadsheet = gc.open_by_key(SPREADSHEET_ID)

worksheet = spreadsheet.worksheet(WORKSHEET_NAME)

print("Clearing worksheet...")

worksheet.clear()

print("Uploading data...")

values = [df.columns.tolist()] + df.fillna("").astype(str).values.tolist()

worksheet.update(
    values=values,
    range_name="A1"
)

print("Finished.")
