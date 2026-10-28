import argparse
import json
import os
import time
from datetime import date, datetime, timedelta

import numpy as np
import pandas as pd
import pendulum
from sqlalchemy import bindparam, create_engine, text
from google.cloud import bigquery

DB_USER = os.getenv("MYSQL_USER", "")
DB_PASS = os.getenv("MYSQL_PASSWORD", "")
DB_HOST = os.getenv("MYSQL_HOST", "100.87.194.79")
DB_PORT = int(os.getenv("MYSQL_PORT", "3306"))
DB_NAME = os.getenv("MYSQL_DATABASE", "")

PROJECT = "euromedica-495509"
DATASET = "database"
TABLE_ID = f"{PROJECT}.{DATASET}.usage_report_testing"
STAGING_TABLE_ID = f"{PROJECT}.{DATASET}.usage_report_testing_staging"
TABLE_EXPIRATION = "2099-01-01 00:00:00+00"

COMPANIES = [
    "EUROHAIRLAB",
    "SKIN+ DEI",
    "EUROSKINLAB",
    "European Slimming Centre",
]

BQ_SCHEMA = [
    bigquery.SchemaField("usage_id", "STRING"),
    bigquery.SchemaField("usage_date", "DATE"),
    bigquery.SchemaField("sales_type", "STRING"),
    bigquery.SchemaField("delivery_note_status", "STRING"),
    bigquery.SchemaField("delivery_note_id", "STRING"),
    bigquery.SchemaField("delivery_note", "STRING"),
    bigquery.SchemaField("invoice_id", "STRING"),
    bigquery.SchemaField("invoice_date", "DATE"),
    bigquery.SchemaField("territory", "STRING"),
    bigquery.SchemaField("client_name", "STRING"),
    bigquery.SchemaField("client_number", "STRING"),
    bigquery.SchemaField("created_by", "STRING"),
    bigquery.SchemaField("item_name", "STRING"),
    bigquery.SchemaField("remark_item", "STRING"),
    bigquery.SchemaField("item_code", "STRING"),
    bigquery.SchemaField("invoice_used_value", "FLOAT64"),
    bigquery.SchemaField("used_value", "FLOAT64"),
    bigquery.SchemaField("used_qty", "INT64"),
    bigquery.SchemaField("duration_minutes", "INT64"),
    bigquery.SchemaField("remarks", "STRING"),
    bigquery.SchemaField("doctor_nik", "STRING"),
    bigquery.SchemaField("doctor", "STRING"),
    bigquery.SchemaField("doctor_point", "FLOAT64"),
    bigquery.SchemaField("beautician_nik", "STRING"),
    bigquery.SchemaField("beautician", "STRING"),
    bigquery.SchemaField("beautician_point", "FLOAT64"),
    bigquery.SchemaField("nurse_nik", "STRING"),
    bigquery.SchemaField("nurse", "STRING"),
    bigquery.SchemaField("nurse_point", "FLOAT64"),
    bigquery.SchemaField("therapist_nik", "STRING"),
    bigquery.SchemaField("therapist", "STRING"),
    bigquery.SchemaField("therapist_point", "FLOAT64"),
]

COLUMNS = [field.name for field in BQ_SCHEMA]

CREATE_TABLE_SQL = f"""
CREATE TABLE IF NOT EXISTS `{TABLE_ID}` (
    usage_id STRING,
    usage_date DATE,
    sales_type STRING,
    delivery_note_status STRING,
    delivery_note_id STRING,
    delivery_note STRING,
    invoice_id STRING,
    invoice_date DATE,
    territory STRING,
    client_name STRING,
    client_number STRING,
    created_by STRING,
    item_name STRING,
    remark_item STRING,
    item_code STRING,
    invoice_used_value FLOAT64,
    used_value FLOAT64,
    used_qty INT64,
    duration_minutes INT64,
    remarks STRING,
    doctor_nik STRING,
    doctor STRING,
    doctor_point FLOAT64,
    beautician_nik STRING,
    beautician STRING,
    beautician_point FLOAT64,
    nurse_nik STRING,
    nurse STRING,
    nurse_point FLOAT64,
    therapist_nik STRING,
    therapist STRING,
    therapist_point FLOAT64
)
PARTITION BY usage_date
CLUSTER BY territory, item_code
OPTIONS (expiration_timestamp = TIMESTAMP '{TABLE_EXPIRATION}')
"""

engine = create_engine(
    f"mysql+pymysql://{DB_USER}:{DB_PASS}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
)


def opt_dict(d, default, *keys):
    for key in keys:
        if not isinstance(d, dict):
            return default
        d = d.get(key)
    return d if d is not None else default


def get_point_commission_scheme(conn):
    MONTH_LIST = [
        "January", "February", "March", "April", "May", "June",
        "July", "August", "September", "October", "November", "December",
    ]

    query_pcs = text("""
        SELECT pcs.parent as 'item_code',
               pcs.designation as 'designation',
               pcs.fiscal_year as 'fiscal_year',
               pcs.monthly as 'month',
               pcs.point as 'on_site_point',
               pcs.commission as 'on_site_commission',
               pcs.mobile_point as 'mobile_point',
               pcs.mobile_commission as 'mobile_commission',
               pcs.training_point as 'training_point',
               pcs.training_commission as 'training_commission'
        FROM `tabPoint Commission Scheme` pcs
        WHERE pcs.parenttype = 'Item' and
              pcs.parentfield = 'point_commission_scheme'
    """)

    pcs_list = conn.execute(query_pcs).mappings().all()
    pcs_dict = {}

    for pcs in pcs_list:
        if pcs['designation']:
            designation = ''
            roles = ['doctor', 'nurse', 'beautician', 'therapist']

            for role in roles:
                if role in pcs['designation'].lower():
                    designation = role
                    if (pcs['item_code'], role) not in pcs_dict:
                        pcs_dict[(pcs['item_code'], role)] = {}
                    break

            if pcs['fiscal_year'] and designation:
                month_idx = MONTH_LIST.index(pcs['month'].split()[0]) if pcs['month'] else 0
                date_key = datetime(int(pcs['fiscal_year']), month_idx + 1, 1).date()

                if date_key not in pcs_dict[(pcs['item_code'], designation)]:
                    pcs_dict[(pcs['item_code'], designation)][date_key] = {}

                pcs_dict[(pcs['item_code'], designation)][date_key].update({
                    'on_site_point': float(pcs['on_site_point'] or 0.0),
                    'on_site_commission': float(pcs['on_site_commission'] or 0.0),
                    'mobile_point': float(pcs['mobile_point'] or 0.0),
                    'mobile_commission': float(pcs['mobile_commission'] or 0.0),
                    'training_point': float(pcs['training_point'] or 0.0),
                    'training_commission': float(pcs['training_commission'] or 0.0),
                })
    return pcs_dict


def execute_extraction(filters, engine):
    f_company = filters.get('company')
    f_from_date = filters.get('from_date')
    f_to_date = filters.get('to_date')
    f_type = filters.get('type')
    f_territory = filters.get('territory')
    f_business = filters.get('business')

    columns, data = [], []

    with engine.connect() as conn:
        query_td = text("""
            SELECT td.fiscal_year, td.durations, td.parent
            FROM `tabTreatment Duration` td
            JOIN `tabItem` i ON i.item_code = td.parent
            WHERE i.company = :company AND td.parenttype = 'Item'
        """)
        treatment_duration_list = conn.execute(query_td, {"company": f_company}).mappings().all()
        treatment_duration_dict = {}
        for td in treatment_duration_list:
            if td['parent'] not in treatment_duration_dict:
                treatment_duration_dict.setdefault(td['parent'], {})
            if td['fiscal_year'] and td['fiscal_year'] not in treatment_duration_dict[td['parent']]:
                key = datetime(int(td['fiscal_year']), 1, 1).date()
                treatment_duration_dict[td['parent']].setdefault(key, td['durations'])

        point_commission_scheme_dict = get_point_commission_scheme(conn)

        query_si = """
            SELECT si.name as 'usage_ref', 
            si.posting_date as 'usage_date', 
            si.territory as 'outlet',
           si.customer_name as 'cust_name', 
           sii.doctor as 'doctor',
           udoctor.employee_number as 'doctor_nik',
           sii.nurse as 'nurse',
           unurse.employee_number as 'nurse_nik',
           sii.second_nurse as 'second_nurse',
           sii.beautician as 'beautician',
           ubeautician.employee_number as 'beautician_nik',
           sii.second_beautician as 'second_beautician',
           sii.therapist as 'therapist',
           utherapist.employee_number as 'therapist_nik',
           sii.second_therapist as 'second_therapist',
           si.usage_type as 'usage_type',
           CASE
               WHEN (sii.item_group = 'Treatment' OR soi.item_group = 'Treatment')
                    AND (sii.income_account LIKE '%revenue from treatment%' OR sii.income_account LIKE '%penjualan treatment%')
                   THEN 'Treatment'
               WHEN (sii.item_group IN ('Retail Product 01', 'Retail Product 02') OR soi.item_group IN ('Retail Product 01', 'Retail Product 02'))
                    AND (sii.income_account LIKE '%revenue from product%' OR sii.income_account LIKE '%penjualan product%')
                   THEN 'Retail'
               WHEN (sii.item_group = 'Treatment' OR soi.item_group = 'Treatment')
                    AND sii.income_account NOT LIKE '%revenue from treatment%' AND sii.income_account NOT LIKE '%penjualan treatment%'
                    AND sii.income_account NOT LIKE '%revenue from product%' AND sii.income_account NOT LIKE '%penjualan product%'
                    AND sii.income_account NOT LIKE '%revenue from meals%' AND sii.income_account NOT LIKE '%penjualan meals%'
                   THEN 'Expired Treatment'
               WHEN (sii.item_group = 'Meals' OR soi.item_group = 'Meals')
                    AND (sii.income_account LIKE '%revenue from meals%' OR sii.income_account LIKE '%penjualan meals%')
                   THEN 'Meals'
               ELSE 'Other'
           END AS 'sales_type',
           si.outstanding_amount as 'outstanding_amount',
           sii.doctor_point_earned as 'doctor_point_earned',
           sii.beautician_point_earned as 'beautician_point_earned',
           sii.nurse_point_earned as 'nurse_point_earned',
           sii.therapist_point_earned as 'therapist_point_earned',
           si.status as 'usage_status',
           sii.sales_order as 'invoice_ref',
           sii.item_code as 'sku',
           REGEXP_REPLACE(sii.item_name,
           '^[[:space:]]+|[[:space:]]+$', '') as 'item_name',
           sii.net_amount as 'used_value', 
           sii.qty as 'used_qty',
           sii.extend_invoice_id as 'extend_invoice_id',
           sii.income_account as 'income_account',
           so.transaction_date as 'invoice_date',
           si.terms as 'remarks',
           si.owner as 'created_by', 
           c.customer_number as 'cust_number', 
           soi.net_rate * sii.qty as 'inv_used_value',
           so.order_type as 'order_type',
           CASE
               WHEN sii.delivered_qty < sii.qty THEN 'Not Completed' 
               ELSE 'Completed' END AS delivery_note_status,
           sii.name as 'sii_name'
            FROM `tabSales Invoice Item` sii
            INNER JOIN `tabSales Invoice` si ON si.name = sii.parent
            LEFT JOIN `tabSales Order Item` soi ON soi.name = sii.so_detail
            LEFT JOIN `tabSales Order` so ON so.name = soi.parent
            LEFT JOIN `tabCustomer` c ON c.name = si.customer
            LEFT JOIN `tabEmployee` udoctor ON udoctor.name = sii.doctor
            LEFT JOIN `tabEmployee` unurse ON unurse.name = sii.nurse
            LEFT JOIN `tabEmployee` utherapist ON utherapist.name = sii.therapist
            LEFT JOIN `tabEmployee` ubeautician ON ubeautician.name = sii.beautician
            WHERE si.posting_date BETWEEN :from_date and :to_date and
                  si.docstatus = 1 and si.status IN ('Paid', 'Unpaid', 'Overdue') and si.company = :company
        """

        if f_type == 'Treatment':
            query_si += " and (sii.item_group = 'Treatment' or soi.item_group = 'Treatment') and (sii.income_account like '%revenue from treatment%' or sii.income_account like '%penjualan treatment%')"
        elif f_type == 'Retail':
            query_si += " and (sii.item_group IN ('Retail Product 01', 'Retail Product 02') or soi.item_group IN ('Retail Product 01', 'Retail Product 02')) and (sii.income_account like '%revenue from product%' or sii.income_account like '%penjualan product%')"
        elif f_type == 'Expired Treatment':
            query_si += " and (sii.item_group = 'Treatment' or soi.item_group = 'Treatment') and ((sii.income_account not like '%revenue from treatment%' and sii.income_account not like '%penjualan treatment%') and (sii.income_account not like '%revenue from product%' and sii.income_account not like '%penjualan product%') and (sii.income_account not like '%revenue from meals%' and sii.income_account not like '%penjualan meals%'))"
        elif f_type == 'Meals':
            query_si += " and (sii.item_group IN ('Meals') or soi.item_group IN ('Meals')) and (sii.income_account like '%revenue from meals%' or sii.income_account like '%penjualan meals%')"

        params = {"from_date": f_from_date, "to_date": f_to_date, "company": f_company}
        if f_territory:
            query_si += " and si.territory = :territory"
            params["territory"] = f_territory
        if f_business:
            query_si += " and si.business = :business"
            params["business"] = f_business

        query_si += " ORDER BY si.posting_date"
        si_q1_res_temp = [dict(row) for row in conn.execute(text(query_si), params).mappings().all()]
        sii_names = [row['sii_name'] for row in si_q1_res_temp]

        si_q2_res_temp = {}
        if sii_names:
            for start in range(0, len(sii_names), 1000):
                batch = sii_names[start:start + 1000]
                query_dn = text("""
                    SELECT `dn`.`name` AS `delivery_note_id`,
                           CASE WHEN `dn`.`docstatus` = 0 THEN 'Draft' WHEN `dn`.`docstatus` = 1 THEN 'Submitted' ELSE 'NULL' END AS 'delivery_note_docstatus',
                           `dni`.`si_detail`
                    FROM `tabDelivery Note Item` `dni`
                    INNER JOIN `tabDelivery Note` `dn` ON `dni`.`parent` = `dn`.`name`
                    WHERE `dni`.`si_detail` IN :sii_names AND `dni`.`docstatus` != 2
                """).bindparams(bindparam("sii_names", expanding=True))
                dn_results = conn.execute(query_dn, {"sii_names": batch}).mappings().all()
                for dn in dn_results:
                    si_q2_res_temp[dn['si_detail']] = dict(dn)

        si_list = []
        for sii in si_q1_res_temp:
            dn_info = si_q2_res_temp.get(sii['sii_name'], {})
            sii.update(dn_info)
            si_list.append(sii)

        query_emp = text("SELECT e.user_id as 'user_id', e.employee_name as 'employee', e.name as 'name' FROM `tabEmployee` e")
        user_id_list = conn.execute(query_emp).mappings().all()

        employee_dict, user_id_dict = {}, {}
        for emp in user_id_list:
            if emp['name'] not in employee_dict:
                employee_dict[emp['name']] = emp['employee']
            if emp['user_id'] not in user_id_dict:
                user_id_dict[emp['user_id']] = emp['employee']

        territory_dict = {}
        for si in si_list:
            if si['usage_status'] in ['Unpaid', 'Overdue'] and (si.get('outstanding_amount') or 0) > 5:
                continue
            if si.get('usage_type') and si['usage_type'].lower() == 'convert':
                continue

            si['used_qty'] = int(si.get('used_qty') or 0)
            si['used_value'] = float(si.get('used_value') or 0)
            si['inv_used_value'] = float(si.get('inv_used_value') or 0)
            si['outstanding_amount'] = int(si.get('outstanding_amount') or 0)
            si['doctor_point_earned'] = int(si.get('doctor_point_earned') or 0)
            si['beautician_point_earned'] = int(si.get('beautician_point_earned') or 0)
            si['nurse_point_earned'] = int(si.get('nurse_point_earned') or 0)
            si['therapist_point_earned'] = int(si.get('therapist_point_earned') or 0)

            if si['created_by'] in user_id_dict:
                si['created_by'] = user_id_dict[si['created_by']]
            elif si.get('income_account') and 'Expired' not in si['income_account']:
                si['created_by'] = 'Admin'
            else:
                si['created_by'] = 'System'

            if si['doctor'] in employee_dict:
                si['doctor'] = employee_dict[si['doctor']]

            for key in ['nurse', 'beautician', 'therapist']:
                if si.get(key) in employee_dict:
                    si[key] = employee_dict[si[key]]
                if si.get(f'second_{key}') in employee_dict:
                    val = employee_dict[si[f'second_{key}']]
                    si[key] = f"{si[key]}, {val}" if si.get(key) else val

            if si['sku'] in treatment_duration_dict:
                valid_years = [y for y in treatment_duration_dict[si['sku']].keys() if y <= si['usage_date']]
                si['duration'] = treatment_duration_dict[si['sku']][max(valid_years)] if valid_years else None
            else:
                si['duration'] = None

            roles = ['doctor', 'nurse', 'beautician', 'therapist']
            for role in roles:
                si[f'{role}_point'], si[f'{role}_commission'] = 0, 0
                earned_flag = si.get(f'{role}_point_earned')
                dict_key = (si['sku'], role)

                if dict_key in point_commission_scheme_dict and earned_flag:
                    valid_dates = [k for k in point_commission_scheme_dict[dict_key].keys() if k <= si['usage_date']]
                    if valid_dates:
                        date_key = max(valid_dates)
                        if si.get('usage_type'):
                            usage_fmt = si['usage_type'].lower().replace(' ', '_')
                            si[f'{role}_point'] = float(point_commission_scheme_dict[dict_key][date_key].get(f'{usage_fmt}_point') or 0.0)
                            si[f'{role}_commission'] = float(point_commission_scheme_dict[dict_key][date_key].get(f'{usage_fmt}_commission') or 0.0)

            if si['outlet'] not in territory_dict:
                territory_dict[si['outlet']] = []
            territory_dict[si['outlet']].append(si)
            si['duration'] = int(si.get('duration') or 0)

        total_all = {'usage_ref': 'Total All Territory', 'used_value': 0.0, 'used_qty': 0}
        for territory, value in territory_dict.items():
            count_value, count_qty = 0.0, 0
            for v in value:
                count_value += (v.get('used_value') or 0.0)
                count_qty += (v.get('used_qty') or 0)
                data.append(v)

            data.append({'usage_ref': 'Total', 'used_value': count_value, 'used_qty': count_qty})
            total_all['used_qty'] += count_qty
            total_all['used_value'] += count_value

        data.append(total_all)
    return data


def extract_usages_df(start_date=None, end_date=None):
    tz = pendulum.timezone("Asia/Jakarta")
    today = pendulum.now(tz).date()

    print("=== Mulai Housekeeping ===")
    print(f"Rentang Ekstraksi : {start_date} s/d {end_date}")

    all_extracted_data = []
    for company in COMPANIES:
        filter_config = {
            "company": company,
            "from_date": start_date,
            "to_date": end_date,
            "type": "",
            "territory": "",
            "business": "",
        }
        print(f"Menarik data untuk {company}...")
        hasil = execute_extraction(filter_config, engine)
        all_extracted_data.extend(hasil)

    jumlah_data = len(all_extracted_data)
    print(f"Total data gabungan berhasil ditarik: {jumlah_data} baris.")

    if jumlah_data == 0:
        print("Data kosong, melewati proses Housekeeping & Insert.")
        return None

    df = pd.DataFrame(all_extracted_data)

    int_columns_usage = [
        'used_qty', 'outstanding_amount', 'doctor_point_earned', 'beautician_point_earned',
        'nurse_point_earned', 'therapist_point_earned', 'duration', 'doctor_point',
        'doctor_commission', 'nurse_point', 'nurse_commission', 'therapist_point',
        'therapist_commission', 'beautician_point', 'beautician_commission',
    ]

    cols_to_fill = [col for col in int_columns_usage if col in df.columns]
    df[cols_to_fill] = df[cols_to_fill].fillna(0).astype(int)

    if df.empty:
        print("Tidak ada data usage untuk rentang ini")
        return pd.DataFrame(columns=[
            'usage_id', 'sales_type', 'usage_date', 'delivery_note_status', 'invoice_id',
        ])

    print(df.shape)

    df_transformed = pd.DataFrame({
        'usage_id': df['usage_ref'],
        'usage_date': df['usage_date'],
        'sales_type': df.get('sales_type', ''),
        'delivery_note_status': df['delivery_note_status'],
        'delivery_note_id': df.get('delivery_note_id'),
        'delivery_note': df.get('delivery_note_docstatus'),
        'invoice_id': df['invoice_ref'],
        'invoice_date': df['invoice_date'],
        'territory': df['outlet'],
        'client_name': df['cust_name'],
        'client_number': df['cust_number'],
        'created_by': df['created_by'],
        'item_name': df['item_name'],
        'remark_item': "",
        'item_code': df['sku'],
        'invoice_used_value': df.get('inv_used_value', 0),
        'used_value': df['used_value'],
        'used_qty': df['used_qty'],
        'duration_minutes': df['duration'],
        'remarks': df['remarks'],
        'doctor_nik': df['doctor_nik'],
        'doctor': df['doctor'],
        'doctor_point': df['doctor_point'],
        'beautician_nik': df['beautician_nik'],
        'beautician': df['beautician'],
        'beautician_point': df['beautician_point'],
        'nurse_nik': df['nurse_nik'],
        'nurse': df['nurse'],
        'nurse_point': df['nurse_point'],
        'therapist_nik': df['therapist_nik'],
        'therapist': df['therapist'],
        'therapist_point': df['therapist_point'],
    })

    date_cols = ["usage_date", "invoice_date"]
    for col in date_cols:
        df_transformed[col] = pd.to_datetime(df_transformed[col], errors="coerce").dt.date

    decimal_cols = [
        "remark_item", "invoice_used_value", "used_value", "duration_minutes",
        "doctor_nik", "doctor_point", "beautician_nik", "beautician_point",
        "nurse_nik", "nurse_point", "therapist_nik", "therapist_point",
    ]
    for col in decimal_cols:
        if col in df_transformed.columns:
            df_transformed[col] = pd.to_numeric(df_transformed[col], errors="coerce").fillna(0)

    df_transformed = df_transformed[~df_transformed['usage_id'].astype(str).str.contains('Total', na=False, case=False)]

    string_columns = [
        'usage_id', 'sales_type', 'delivery_note_status', 'delivery_note_id', 'delivery_note',
        'invoice_id', 'territory', 'client_name', 'client_number', 'created_by',
        'item_name', 'remark_item', 'item_code', 'remarks', 'doctor_nik', 'doctor',
        'beautician_nik', 'beautician', 'nurse_nik', 'nurse', 'therapist_nik', 'therapist',
    ]

    for col in string_columns:
        if col in df_transformed.columns:
            df_transformed[col] = df_transformed[col].astype(object)
            df_transformed[col] = df_transformed[col].apply(lambda x: '' if pd.isna(x) else str(x))

    if 'sales_type' not in df_transformed.columns:
        print("PERINGATAN: kolom sales_type tidak ada, cek CASE di query execute_extraction")
    else:
        print(df_transformed['sales_type'].value_counts(dropna=False))

    df_transformed = df_transformed.replace({np.nan: None, pd.NaT: None})

    return df_transformed


def ensure_target_table(client):
    client.query(CREATE_TABLE_SQL).result()
    client.query(
        f"ALTER TABLE `{TABLE_ID}` SET OPTIONS "
        f"(expiration_timestamp = TIMESTAMP '{TABLE_EXPIRATION}')"
    ).result()


def load_to_bigquery(df, start_date, end_date):
    if df is None or df.empty:
        print("DataFrame kosong, tidak load ke BigQuery.")
        return

    df_out = df[[column for column in COLUMNS if column in df.columns]].copy()

    for column in ["usage_date", "invoice_date"]:
        df_out[column] = pd.to_datetime(df_out[column], errors="coerce").dt.date

    for column in ["doctor_point", "beautician_point", "nurse_point", "therapist_point"]:
        df_out[column] = pd.to_numeric(df_out[column], errors="coerce").astype("float64")

    df_out = df_out.replace({np.nan: None, pd.NaT: None})

    temp_parquet = f"usage_report_testing_{datetime.now().strftime('%Y%m%d_%H%M%S')}.parquet"

    try:
        df_out.to_parquet(temp_parquet, index=False)

        client = bigquery.Client()
        ensure_target_table(client)

        job_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            schema=BQ_SCHEMA,
        )
        with open(temp_parquet, "rb") as source_file:
            job = client.load_table_from_file(source_file, STAGING_TABLE_ID, job_config=job_config)
        job.result()
        print(f"Loaded staging {STAGING_TABLE_ID}: {job.output_rows} rows")

        column_list = ", ".join(f"`{column}`" for column in COLUMNS)
        transaction_sql = f"""
            BEGIN TRANSACTION;
            DELETE FROM `{TABLE_ID}`
            WHERE usage_date BETWEEN DATE '{start_date}' AND DATE '{end_date}';
            INSERT INTO `{TABLE_ID}` ({column_list})
            SELECT {column_list} FROM `{STAGING_TABLE_ID}`;
            COMMIT TRANSACTION;
        """
        client.query(transaction_sql).result()
        print(f"Deleted + inserted range {start_date} s/d {end_date} ke {TABLE_ID}")

        client.query(
            f"ALTER TABLE `{TABLE_ID}` SET OPTIONS "
            f"(expiration_timestamp = TIMESTAMP '{TABLE_EXPIRATION}')"
        ).result()

        try:
            client.query(f"TRUNCATE TABLE `{STAGING_TABLE_ID}`").result()
            print(f"Staging dikosongkan: {STAGING_TABLE_ID}")
        except Exception as exc:
            print(f"Warning: gagal cleanup staging: {exc}")
    finally:
        try:
            os.remove(temp_parquet)
        except OSError:
            pass


def parse_date(value, label):
    if not value:
        return None
    try:
        return datetime.strptime(value, "%Y-%m-%d").date()
    except ValueError as exc:
        raise SystemExit(f"{label} harus format YYYY-MM-DD: {value}") from exc


def main():
    parser = argparse.ArgumentParser(description="Usage Report Testing ETL (MariaDB -> BigQuery)")
    parser.add_argument("--start", default=os.getenv("START_DATE", ""), help="usage_date awal (YYYY-MM-DD), kosong = 90 hari lalu")
    parser.add_argument("--end", default=os.getenv("END_DATE", ""), help="usage_date akhir (YYYY-MM-DD), kosong = hari ini WIB")
    parser.add_argument("--no-load", action="store_true")
    args = parser.parse_args()

    if not (DB_USER and DB_PASS and DB_NAME):
        raise SystemExit("Set env MYSQL_USER, MYSQL_PASSWORD, MYSQL_DATABASE")

    tz = pendulum.timezone("Asia/Jakarta")
    today = pendulum.now(tz).date()
    start_date = parse_date(args.start, "start") or (today - timedelta(days=90))
    end_date = parse_date(args.end, "end") or today

    if start_date > end_date:
        raise SystemExit("start tidak boleh lebih besar dari end")

    print(
        f"Window: {start_date.strftime('%Y-%m-%d')} s/d "
        f"{end_date.strftime('%Y-%m-%d')}"
    )

    t0 = time.time()
    df = extract_usages_df(
        start_date=start_date.strftime("%Y-%m-%d"),
        end_date=end_date.strftime("%Y-%m-%d"),
    )

    if df is None or df.empty:
        print("Tidak ada data.")
        return

    print(f"Rows final: {len(df):,}")

    if not args.no_load:
        load_to_bigquery(df, start_date.strftime("%Y-%m-%d"), end_date.strftime("%Y-%m-%d"))

    print(f"Selesai dalam {(time.time() - t0) / 60:.1f} menit")


if __name__ == "__main__":
    main()
