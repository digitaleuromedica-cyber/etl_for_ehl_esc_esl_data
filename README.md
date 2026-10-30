# Euromedica ETL

Kumpulan pipeline ETL untuk memindahkan data operasional Euromedica dari ERPNext API, MariaDB ERP, Cekat AI, dan GoApp ke BigQuery. Pipeline utama dijalankan melalui GitHub Actions, dengan sebagian script dapat dijalankan manual untuk kebutuhan backfill.

Repository: [digitaleuromedica-cyber/etl_for_ehl_esc_esl_data](https://github.com/digitaleuromedica-cyber/etl_for_ehl_esc_esl_data)

## Daftar Isi

- [Arsitektur](#arsitektur)
- [Struktur Repository](#struktur-repository)
- [Sumber Data dan Tujuan](#sumber-data-dan-tujuan)
- [Katalog Workflow](#katalog-workflow)
- [Katalog Script](#katalog-script)
- [Detail ETL](#detail-etl)
- [Tabel BigQuery](#tabel-bigquery)
- [Environment dan Secrets](#environment-dan-secrets)
- [Menjalankan ETL](#menjalankan-etl)
- [Schedule dan Timezone](#schedule-dan-timezone)
- [Catatan Operasional](#catatan-operasional)
- [Troubleshooting](#troubleshooting)
- [Catatan Keamanan](#catatan-keamanan)
- [Menambah ETL Baru](#menambah-etl-baru)

## Arsitektur

```mermaid
flowchart LR
    ERP[ERPNext API] --> GHA[GitHub Actions]
    DB[(MariaDB ERP via Tailscale)] --> GHA
    CEKAT[Cekat AI API] --> GHA
    GOAPP[GoApp API] --> GHA
    GHA --> RAW[BigQuery: raw]
    GHA --> PROD[BigQuery: database]
    GHA --> SHEETS[Google Sheets]
```

Komponen utama:

- **GitHub Actions** menjalankan ETL sesuai jadwal atau manual.
- **Tailscale** menghubungkan runner ke MariaDB read-only.
- **Google Service Account** (`GCP_SA_KEY`) dipakai untuk akses BigQuery.
- **BigQuery project**: `euromedica-495509`
- **Dataset**: `raw` dan `database`

## Struktur Repository

```text
.
├── .github/
│   └── workflows/
│       ├── cekat_etl.yml
│       ├── customer_history_category_etl.yml
│       ├── erp_etl.yml
│       ├── full_conversation_etl.yml
│       ├── goapp_etl.yml
│       ├── manual_rerun.yml
│       └── usage_report_etl.yml
├── sql/
│   └── cekat_data_book_ehl_esc_esl.sql
├── cekat_data_book_ehl_esc_esl.py
├── etl_all_boards_cekat_ehl_esc_esl.py
├── etl_boards_calendar_ehl_esc_esl.py
├── etl_boards_tracker__ehl_esc_esl.py
├── etl_conversation_cekat__ehl_esc_esl.py
├── etl_customer_history_category.py
├── etl_goapp_conversation.py
├── etl_messages_cekat_ads__ehl_esc_esl.py
├── etl_messages_cekat_ads__ehl_esc_esl_v2.py
├── etl_usage_report.py
├── etl_usage_report_esc_esl_ehl.py
├── etl_usage_report_skin_slim.py
├── full_conversation_esc_esl_ehl.py
└── README.md
```

## Sumber Data dan Tujuan

### 1. Cekat AI API

Dipakai oleh:

- `etl_boards_tracker__ehl_esc_esl.py`
- `etl_all_boards_cekat_ehl_esc_esl.py`
- `etl_boards_calendar_ehl_esc_esl.py`
- `etl_conversation_cekat__ehl_esc_esl.py`
- `etl_messages_cekat_ads__ehl_esc_esl.py`
- `etl_messages_cekat_ads__ehl_esc_esl_v2.py`
- `full_conversation_esc_esl_ehl.py`

Endpoint utama:

- `https://api.cekat.ai/api/crm/boards`
- `https://api.cekat.ai/api/crm/boards/{board_id}/items`
- `https://api.cekat.ai/api/conversations`
- `https://api.cekat.ai/api/messages`

Autentikasi memakai `CEKAT_API_KEY` dengan header `Authorization: Bearer`.

### 2. ERPNext API

Dipakai oleh:

- `etl_usage_report_skin_slim.py`
- `etl_usage_report_esc_esl_ehl.py`

Endpoint:

- `POST https://erpeuromedicagroup.com/api/method/login`
- `POST https://erpeuromedicagroup.com/api/method/frappe.desk.query_report.run`

Report yang dipakai: **Usage Report**.

### 3. MariaDB ERP

Dipakai oleh:

- `etl_usage_report.py`
- `etl_customer_history_category.py`

Akses dilakukan melalui Tailscale menggunakan user read-only. Host production dapat memakai `orchestrator` atau `100.87.194.79`.

### 4. GoApp API

Dipakai oleh:

- `etl_goapp_conversation.py`

Base URL: `https://api.goapp.co.id`. Autentikasi memakai `GOAPP_API_KEY`.

### 5. BigQuery dan Google Sheets

Semua output akhir berada di:

- `euromedica-495509.raw.*`
- `euromedica-495509.database.*`

Script `cekat_data_book_ehl_esc_esl.py` menjalankan SQL ke BigQuery lalu mengirim hasilnya ke Google Sheets.

## Katalog Workflow

| Workflow | Jadwal | Script | Target utama |
|---|---|---|---|
| [`erp_etl.yml`](.github/workflows/erp_etl.yml) | `37 19 * * *` | `etl_usage_report_skin_slim.py`, `etl_usage_report_esc_esl_ehl.py` | `raw.raw_usage_skin_slim`, `database.usage_report_skin_slim`, `raw.raw_usage_esc_esl_ehl`, `database.usage_report_esc_esl_ehl` |
| [`goapp_etl.yml`](.github/workflows/goapp_etl.yml) | `38 19 * * *` | `etl_goapp_conversation.py` | `raw.staging_goapp_conversation` → `raw.goapp_conversation` |
| [`cekat_etl.yml`](.github/workflows/cekat_etl.yml) | `39 19 * * *` | `etl_boards_tracker__ehl_esc_esl.py`, `etl_all_boards_cekat_ehl_esc_esl.py`, `etl_boards_calendar_ehl_esc_esl.py`, `etl_conversation_cekat__ehl_esc_esl.py`, `etl_messages_cekat_ads__ehl_esc_esl_v2.py` | `raw.boards_tracker_ehl_esc_esl`, `raw.all_boards_cekat_ehl_esc_esl`, `raw.boards_calendar_ehl_esc_esl`, `database.conversation_ehl_esc_esl`, `raw.ads_cekat_ehl_esc_esl` |
| [`customer_history_category_etl.yml`](.github/workflows/customer_history_category_etl.yml) | `10 20 * * *` | `etl_customer_history_category.py` | `database.customer_history_category` |
| [`usage_report_etl.yml`](.github/workflows/usage_report_etl.yml) | `30 20 * * *` | `etl_usage_report.py` | `database.usage_report` |
| [`full_conversation_etl.yml`](.github/workflows/full_conversation_etl.yml) | `5 22 * * *` | `full_conversation_esc_esl_ehl.py` | `database.full_conversation_esc_esl_ehl` |
| [`manual_rerun.yml`](.github/workflows/manual_rerun.yml) | Manual | Pilih satu script atau `Jalankan Semua Script Cekat AI` | Sesuai script |

Catatan:

- Semua cron GitHub Actions memakai **UTC**.
- Workflow scheduled hanya berjalan jika file workflow sudah ada di branch default.
- `manual_rerun.yml` tidak mencakup semua workflow; `customer_history_category_etl.yml` dan `usage_report_etl.yml` dijalankan dari workflow masing-masing.

## Katalog Script

| Script | Status | Workflow | Sumber | Target | Mode load |
|---|---|---|---|---|---|
| `etl_boards_tracker__ehl_esc_esl.py` | Scheduled | `cekat_etl.yml` | Cekat boards `Tracker ESC`, `Tracker ESL`, `Tracker Eurohairlab` | `raw.boards_tracker_ehl_esc_esl` | Full replace |
| `etl_all_boards_cekat_ehl_esc_esl.py` | Scheduled | `cekat_etl.yml` | Semua board Cekat kecuali tracker | `raw.all_boards_cekat_ehl_esc_esl` | Full replace |
| `etl_boards_calendar_ehl_esc_esl.py` | Scheduled | `cekat_etl.yml` | Board calendar Cekat | `raw.boards_calendar_ehl_esc_esl` | Full replace |
| `etl_conversation_cekat__ehl_esc_esl.py` | Scheduled | `cekat_etl.yml` | Cekat conversations, window 2 hari | `raw.staging_conversation_ehl_esc_esl` → `database.conversation_ehl_esc_esl` | Delete + insert by `id` |
| `etl_messages_cekat_ads__ehl_esc_esl_v2.py` | Scheduled | `cekat_etl.yml` | Cekat messages, window 2 hari | `raw.ads_cekat_staging_ehl_esc_esl` → `raw.ads_cekat_ehl_esc_esl` | Delete + insert by `id` |
| `etl_messages_cekat_ads__ehl_esc_esl.py` | Manual/legacy | `manual_rerun.yml` | Cekat messages, window 2 hari | `raw.ads_cekat_staging_ehl_esc_esl` → `raw.ads_cekat_ehl_esc_esl` | Delete + insert by `id` |
| `etl_goapp_conversation.py` | Scheduled | `goapp_etl.yml` | GoApp conversation API, window 30 hari | `raw.staging_goapp_conversation` → `raw.goapp_conversation` | Delete + insert by `id` |
| `etl_usage_report_skin_slim.py` | Scheduled | `erp_etl.yml` | ERP API Usage Report, SKIN+ DEI, window 1 bulan | `raw.raw_usage_skin_slim` → `database.usage_report_skin_slim` | Full replace |
| `etl_usage_report_esc_esl_ehl.py` | Scheduled | `erp_etl.yml` | ERP API Usage Report, EHL/ESC/ESL, window 2 bulan | `raw.raw_usage_esc_esl_ehl` → `database.usage_report_esc_esl_ehl` | Full replace |
| `etl_usage_report.py` | Scheduled | `usage_report_etl.yml` | MariaDB ERP | `database.usage_report_staging` → `database.usage_report` | Delete range + insert |
| `etl_customer_history_category.py` | Scheduled | `customer_history_category_etl.yml` | MariaDB ERP | `database.staging_customer_history_category` → `database.customer_history_category` | Full replace |
| `full_conversation_esc_esl_ehl.py` | Scheduled | `full_conversation_etl.yml` | Cekat messages | `database._stg_full_conversation_esc_esl_ehl_<uuid>` → `database.full_conversation_esc_esl_ehl` | MERGE by `id` |
| `cekat_data_book_ehl_esc_esl.py` | Standalone | Tidak ada workflow | BigQuery SQL + Google Sheets | Google Sheets `cekat_data_book` | Overwrite worksheet |

## Detail ETL

### Cekat Boards Tracker

File: [`etl_boards_tracker__ehl_esc_esl.py`](etl_boards_tracker__ehl_esc_esl.py)

- Sumber: Cekat API board items.
- Board: `Tracker ESC`, `Tracker ESL`, `Tracker Eurohairlab`.
- Target: `raw.boards_tracker_ehl_esc_esl`.
- Load: full replace (`WRITE_TRUNCATE`).
- Deduplikasi berdasarkan `item_id`.
- Board ID dikonfigurasi di `BOARD_CONFIG`.

### Cekat All Boards

File: [`etl_all_boards_cekat_ehl_esc_esl.py`](etl_all_boards_cekat_ehl_esc_esl.py)

- Sumber: Cekat API board items.
- Target: `raw.all_boards_cekat_ehl_esc_esl`.
- Load: full replace.
- Deduplikasi berdasarkan `item_id`.

### Cekat Boards Calendar

File: [`etl_boards_calendar_ehl_esc_esl.py`](etl_boards_calendar_ehl_esc_esl.py)

- Sumber: Cekat API board items.
- Board yang dikecualikan mengikuti `EXCLUDE_BOARDS`, termasuk board leads, data book, IG, dan tracker.
- Target: `raw.boards_calendar_ehl_esc_esl`.
- Load: full replace.
- Menambahkan `source_board_id` dan `board_name`.
- Deduplikasi berdasarkan `item_id`.

### Cekat Conversation

File: [`etl_conversation_cekat__ehl_esc_esl.py`](etl_conversation_cekat__ehl_esc_esl.py)

- Sumber: Cekat conversations API.
- Window: 2 hari terakhir.
- Staging: `raw.staging_conversation_ehl_esc_esl`.
- Target: `database.conversation_ehl_esc_esl`.
- Load: staging replace, lalu `DELETE` + `INSERT` berdasarkan `id`.
- Menambahkan waktu WIB pada data.

### Cekat Messages / Ads

File: [`etl_messages_cekat_ads__ehl_esc_esl_v2.py`](etl_messages_cekat_ads__ehl_esc_esl_v2.py)

- Sumber: Cekat messages API.
- Window: 2 hari terakhir.
- Staging: `raw.ads_cekat_staging_ehl_esc_esl`.
- Target: `raw.ads_cekat_ehl_esc_esl`.
- Load: staging replace, lalu `DELETE` + `INSERT` berdasarkan `id`.
- Memiliki retry, exponential backoff, dan penanganan rate limit 429.
- Versi lama `etl_messages_cekat_ads__ehl_esc_esl.py` tetap tersedia untuk manual/legacy.

### GoApp Conversation

File: [`etl_goapp_conversation.py`](etl_goapp_conversation.py)

- Sumber: GoApp conversation API.
- Window: 30 hari terakhir.
- Staging: `raw.staging_goapp_conversation`.
- Target: `raw.goapp_conversation`.
- Load: staging replace, lalu `DELETE` + `INSERT` berdasarkan `id`.
- Melakukan deduplikasi berdasarkan `id`.

### ERP Usage Report SKIN+ DEI

File: [`etl_usage_report_skin_slim.py`](etl_usage_report_skin_slim.py)

- Sumber: ERP API report `Usage Report`.
- Company: `SKIN+ DEI`.
- Window: awal bulan lalu s/d tanggal eksekusi.
- Raw: `raw.raw_usage_skin_slim`.
- Target: `database.usage_report_skin_slim`.
- Load: `CREATE OR REPLACE TABLE` dari raw.

### ERP Usage Report EHL / ESC / ESL

File: [`etl_usage_report_esc_esl_ehl.py`](etl_usage_report_esc_esl_ehl.py)

- Sumber: ERP API report `Usage Report`.
- Company: `EUROHAIRLAB`, `European Slimming Centre`, `EUROSKINLAB`.
- Window: awal dua bulan lalu s/d tanggal eksekusi.
- Raw: `raw.raw_usage_esc_esl_ehl`.
- Target: `database.usage_report_esc_esl_ehl`.
- Load: `CREATE OR REPLACE TABLE` dari raw.

### Usage Report MariaDB

File: [`etl_usage_report.py`](etl_usage_report.py)

- Sumber: MariaDB ERP read-only via Tailscale.
- Tabel sumber antara lain: `tabSales Invoice`, `tabSales Invoice Item`, `tabDelivery Note`, `tabDelivery Note Item`, `tabSales Order`, `tabSales Order Item`, `tabCustomer`, `tabEmployee`, `tabItem`, `tabTreatment Duration`, dan `tabPoint Commission Scheme`.
- Window default: 90 hari terakhir.
- Staging: `database.usage_report_staging`.
- Target: `database.usage_report`.
- Load: hapus range `usage_date`, lalu insert dari staging.
- CLI:
  - `--start YYYY-MM-DD`
  - `--end YYYY-MM-DD`
  - `--no-load`
- Manual dispatch menyediakan input `start_date` dan `end_date`.

### Customer History Category

File: [`etl_customer_history_category.py`](etl_customer_history_category.py)

- Sumber: MariaDB ERP.
- Tabel sumber:
  - `tabCustomer History Category`
  - `tabClient Category Data`
  - `tabCustomer`
- Filter: hanya customer dengan `disabled = 0`.
- Grain: latest status per `parent` + `brand`.
- Penentuan latest: `MAX(idx)` per `parent` dan `brand`.
- Brand diturunkan dari `status_territory`:
  - `Sempvrna`
  - `SKIN+`
  - `SLIM+`
  - `ESC`
  - `ESL`
  - `EHL`
- Kolom tambahan: `brand`, `customer_name`, `contact_no`.
- Staging: `database.staging_customer_history_category`.
- Target: `database.customer_history_category`.
- Load: full replace dengan `CREATE OR REPLACE TABLE`.
- `creation` dan `modified` dikonversi dari WIB ke UTC.
- `status_date` disimpan sebagai `DATE`.
- `status_more_info` disimpan sebagai `STRING` berisi JSON.
- Output diurutkan `status_date ASC, idx ASC` saat extract, tetapi urutan tabel BigQuery tetap harus memakai `ORDER BY` saat query.

### Full Conversation ESC / ESL / EHL

File: [`full_conversation_esc_esl_ehl.py`](full_conversation_esc_esl_ehl.py)

- Sumber: Cekat messages API.
- Window default: H-1 WIB.
- Bisa dioverride dengan `CEKAT_START_DATE`, `CEKAT_END_DATE`, dan `CEKAT_LOOKBACK_DAYS`.
- Staging: `database._stg_full_conversation_esc_esl_ehl_<uuid>`.
- Target: `database.full_conversation_esc_esl_ehl`.
- Load: `MERGE` berdasarkan `id`.
- Update hanya jika `updated_at` source lebih baru.

### Cekat Data Book

File: [`cekat_data_book_ehl_esc_esl.py`](cekat_data_book_ehl_esc_esl.py)

- Sumber: query SQL di `sql/cekat_data_book_ehl_esc_esl.sql`.
- Script menjalankan query ke BigQuery, lalu mengirim hasilnya ke Google Sheets worksheet `cekat_data_book`.
- Tidak menulis hasil ke tabel BigQuery baru; tabel `database.cekat_data_book_ehl_esc_esl` hanya didefinisikan sebagai konstanta yang saat ini tidak dipakai.
- Membutuhkan kredensial Google, misalnya `service-account.json` melalui `GOOGLE_APPLICATION_CREDENTIALS`.
- Tidak dijalankan oleh workflow; dijalankan manual.

## Tabel BigQuery

| Tabel | Isi | Mode |
|---|---|---|
| `raw.boards_tracker_ehl_esc_esl` | Board tracker ESC/ESL/EHL | Full replace |
| `raw.all_boards_cekat_ehl_esc_esl` | Semua board Cekat selain tracker | Full replace |
| `raw.boards_calendar_ehl_esc_esl` | Board calendar Cekat | Full replace |
| `raw.staging_conversation_ehl_esc_esl` | Staging conversation | Full replace |
| `database.conversation_ehl_esc_esl` | Conversation production | Delete + insert |
| `raw.ads_cekat_staging_ehl_esc_esl` | Staging messages | Full replace |
| `raw.ads_cekat_ehl_esc_esl` | Messages/ads production | Delete + insert |
| `raw.staging_goapp_conversation` | Staging GoApp conversation | Full replace |
| `raw.goapp_conversation` | GoApp conversation | Delete + insert |
| `raw.raw_usage_skin_slim` | Raw ERP usage SKIN+ DEI | Full replace |
| `database.usage_report_skin_slim` | Usage report SKIN+ DEI | Full replace |
| `raw.raw_usage_esc_esl_ehl` | Raw ERP usage EHL/ESC/ESL | Full replace |
| `database.usage_report_esc_esl_ehl` | Usage report EHL/ESC/ESL | Full replace |
| `database.usage_report_staging` | Staging usage report MariaDB | Full replace |
| `database.usage_report` | Usage report MariaDB | Delete range + insert |
| `database.staging_customer_history_category` | Staging customer history | Full replace |
| `database.customer_history_category` | Latest status customer per parent+brand | Full replace |
| `database.full_conversation_esc_esl_ehl` | Full conversation Cekat | MERGE |

## Environment dan Secrets

Secret GitHub yang dipakai:

| Secret | Dipakai untuk |
|---|---|
| `MYSQL_HOST` | Host MariaDB |
| `MYSQL_PORT` | Port MariaDB |
| `MYSQL_USER` | User read-only |
| `MYSQL_PASSWORD` | Password read-only |
| `MYSQL_DATABASE` | Nama database ERP |
| `TS_OAUTH_CLIENT_ID` | Tailscale OAuth client |
| `TS_OAUTH_SECRET` | Tailscale OAuth secret |
| `GCP_SA_KEY` | Service account BigQuery |
| `CEKAT_API_KEY` | API key Cekat |
| `GOAPP_API_KEY` | API key GoApp |

Setup Tailscale:

1. OAuth client harus memiliki scope **`auth_keys` (writable)**.
2. Gunakan tag `tag:euromedica-staff`.
3. ACL harus mengizinkan tag tersebut ke `orchestrator:3306`.
4. `TS_OAUTH_SECRET` disimpan tanpa query string. Jangan menambahkan `?ephemeral=false`.
5. Workflow akan gagal cepat jika secret mengandung karakter `?`.

Jangan menulis nilai secret di README, issue, commit, atau log.

## Menjalankan ETL

### Prasyarat

- Python 3.13
- Akses ke MariaDB via Tailscale untuk ETL database
- Google Cloud credentials untuk BigQuery
- API key Cekat/GoApp untuk ETL terkait

### Install dependency

Untuk ETL yang memakai MariaDB:

```bash
python -m pip install --upgrade pip
pip install pandas numpy pyarrow PyMySQL SQLAlchemy pendulum google-cloud-bigquery db-dtypes
```

Untuk ETL Cekat/GoApp/ERP:

```bash
python -m pip install --upgrade pip
pip install requests pandas pyarrow python-dateutil google-cloud-bigquery numpy google-auth db-dtypes
```

### Contoh run lokal

Customer History Category:

```bash
export MYSQL_HOST=100.87.194.79
export MYSQL_PORT=3306
export MYSQL_USER=...
export MYSQL_PASSWORD=...
export MYSQL_DATABASE=...

python etl_customer_history_category.py
```

Usage Report:

```bash
python etl_usage_report.py \
  --start 2026-01-01 \
  --end 2026-10-31 \
  --no-load
```

### Manual dispatch

| Workflow | Input |
|---|---|
| `usage_report_etl.yml` | `start_date`, `end_date` |
| `manual_rerun.yml` | `etl_script` |
| Workflow ERP/Cekat/GoApp/full conversation/customer history | Tidak ada input khusus |

Gunakan `--no-load` atau range kecil saat testing agar tidak menimpa data produksi.

## Schedule dan Timezone

| Workflow | Cron | UTC | WIB (UTC+7) |
|---|---|---|---|
| `erp_etl.yml` | `37 19 * * *` | 19:37 | 02:37 |
| `goapp_etl.yml` | `38 19 * * *` | 19:38 | 02:38 |
| `cekat_etl.yml` | `39 19 * * *` | 19:39 | 02:39 |
| `customer_history_category_etl.yml` | `10 20 * * *` | 20:10 | 03:10 |
| `usage_report_etl.yml` | `30 20 * * *` | 20:30 | 03:30 |
| `full_conversation_etl.yml` | `5 22 * * *` | 22:05 | 05:05 |

ETL database memakai timezone `Asia/Jakarta` untuk menentukan window default. Schedule GitHub Actions memakai UTC.

## Catatan Operasional

- **Full replace** mengganti seluruh isi tabel target. Gunakan untuk data snapshot atau backfill/reset.
- **Delete + insert** menghapus baris berdasarkan key lalu memasukkan data baru dari staging.
- **MERGE** dipakai full conversation untuk update/insert berdasarkan `id`.
- **Staging** dipakai untuk memisahkan proses extract dari update target. Staging biasanya dikosongkan setelah load berhasil.
- **Full backfill** sebaiknya dipecah per bulan atau per company untuk menghindari waktu proses dan memori berlebih.
- **Dependency belum di-pin**. Perubahan versi pandas/pyarrow dapat mengubah parsing tanggal atau tipe data.
- **`manual_rerun.yml`** bukan pengganti semua workflow. Opsi `Jalankan Semua Script Cekat AI` saat ini menjalankan tracker, all boards, calendar, conversation, messages v1, usage report SKIN+ DEI, GoApp conversation, dan usage report EHL/ESC/ESL. Opsi ini tidak menjalankan messages v2, full conversation, customer history category, atau usage report MariaDB.
- **Urutan BigQuery**: tabel BigQuery tidak menyimpan urutan baris. Gunakan `ORDER BY` saat query, misalnya:
  ```sql
  SELECT *
  FROM `euromedica-495509.database.customer_history_category`
  ORDER BY status_date ASC, idx ASC;
  ```

  Cek duplikat dengan:
  ```sql
  SELECT contact_no, COUNT(*) AS jumlah
  FROM `euromedica-495509.database.customer_history_category`
  WHERE contact_no IS NOT NULL AND contact_no <> ''
  GROUP BY contact_no
  HAVING COUNT(*) > 1
  ORDER BY jumlah DESC;
  ```

## Troubleshooting

### Koneksi MySQL gagal

- Pastikan Tailscale aktif dan host MariaDB reachable.
- Periksa `MYSQL_HOST`, `MYSQL_PORT`, `MYSQL_USER`, `MYSQL_PASSWORD`, dan `MYSQL_DATABASE`.
- Cek step `Verify MySQL Connectivity` di workflow.

### Tailscale: `invalid key` atau `unknown attribute "?preauthorized"`

- `TS_OAUTH_SECRET` harus berisi hanya nilai `tskey-client-...`.
- Hapus `?ephemeral=false`, spasi, enter, atau tanda kutip.
- Pastikan OAuth client memiliki scope `auth_keys` dan tag `tag:euromedica-staff`.

### `MySQL server has gone away`

- Query terlalu lama atau koneksi idle melewati `wait_timeout`.
- Perkecil window extract atau pecah proses backfill.
- Tambahkan retry/reconnect jika diperlukan.

### Schema target berbeda dengan staging

- Target dan staging harus memiliki kolom dan tipe yang sesuai.
- Untuk perubahan schema, jalankan mode replace atau recreate tabel target sesuai DDL baru.

### Proses terlihat hang tanpa log

- Python dapat membuffer stdout di GitHub Actions.
- Tambahkan `PYTHONUNBUFFERED: "1"` atau jalankan `python -u`.

### Parsing tanggal gagal

Contoh error:

```text
ValueError: time data "...+00:00" doesn't match format ...%f%z
```

Penyebab: format timestamp campuran, ada yang memakai microsecond dan ada yang tidak.

Solusi:

```python
pd.to_datetime(series, format="ISO8601", utc=True)
```

atau:

```python
pd.to_datetime(series, format="mixed", utc=True)
```

### Cekat rate limit

- Script messages v2 memiliki retry/backoff dan penanganan HTTP 429.
- Jika berulang, kurangi frekuensi run atau perkecil window.

### Report ERP gagal

- Pastikan akun ERP memiliki akses ke report.
- Cek nama report dan filter yang dikirim.
- Prepared report yang rusak dapat menyebabkan error; gunakan `ignore_prepared_report` bila tersedia.

### BigQuery tidak urut

- BigQuery tidak menyimpan urutan baris.
- Tambahkan `ORDER BY` pada query, bukan mengandalkan urutan hasil load.

## Catatan Keamanan

- Beberapa script ERP API saat ini masih menyimpan username/password langsung di source code. Nilainya tidak ditampilkan di README.
- Rekomendasi: pindahkan semua credential ke GitHub Secrets dan hapus dari source.
- Gunakan user MariaDB read-only dan service account GCP dengan hak minimum.
- Jangan commit parquet hasil extract atau log yang berisi data pelanggan.
- Review akses `GCP_SA_KEY`, `MYSQL_*`, `TS_OAUTH_*`, `CEKAT_API_KEY`, dan `GOAPP_API_KEY` secara berkala.

## Menambah ETL Baru

Checklist:

1. Tentukan sumber data dan endpoint/tabel yang dipakai.
2. Tentukan target BigQuery dan grain data.
3. Tentukan metode load:
   - full replace,
   - delete + insert,
   - MERGE dengan key yang unik.
4. Buat script dengan environment variable, bukan credential hardcoded.
5. Tambahkan workflow di `.github/workflows/`.
6. Tentukan cron UTC dan konversi ke WIB.
7. Tambahkan secret yang dibutuhkan.
8. Uji dengan range kecil dan `--no-load` bila tersedia.
9. Pastikan proses idempotent dan aman dijalankan ulang.
10. Update README ini.
