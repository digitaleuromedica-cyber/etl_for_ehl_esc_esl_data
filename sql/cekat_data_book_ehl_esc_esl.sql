

CREATE TEMP FUNCTION 
clean_msisdn(msisdn ANY TYPE) AS 
( ( 
  SELECT 
    CASE 
      WHEN REGEXP_CONTAINS(num, r'^62') THEN num 
      WHEN REGEXP_CONTAINS(num, r'^08') THEN CONCAT('62', SUBSTR(num, 2)) 
      WHEN REGEXP_CONTAINS(num, r'^8') THEN CONCAT('62', num) 
      ELSE num 
    END 
  FROM ( 
    SELECT REGEXP_REPLACE(CAST(msisdn AS STRING), r'[^0-9]', '') AS num 
  ) 
) );

with

fact_transaction as (
    select 
        TO_HEX(MD5(CONCAT(
      CAST(transaction_date AS DATE),
      '|',
      CASE
        WHEN company = 'European Slimming Centre' THEN 'ESC'
        WHEN company = 'EUROSKINLAB' THEN 'ESL'
        WHEN company = 'EUROHAIRLAB' THEN 'EHL'
      END,
      '|',
      clean_msisdn(contact_no)
    ))) AS transaction_id,
      cast(transaction_date as date) transaction_date, 
      case 
        when company = 'European Slimming Centre' then 'ESC'
        when company = 'EUROSKINLAB' then 'ESL'
        when company = 'EUROHAIRLAB' then 'EHL'
      end as brand,
      clean_msisdn(contact_no) contact_no,
      --contact_no,
      sum(cast(collection as numeric)) total_collection
    FROM `euromedica-495509.database.fact_transaction_esc_esl` t
    left join  euromedica-495509.database.dim_customer c on t.customer_number = c.customer_number
    where transaction_date >= '2026-01-01'
    and company in ('European Slimming Centre','EUROSKINLAB','EUROHAIRLAB')
    and collection > 0
    group by 1,2,3,4
    order by 1,2,4,4

),

booking AS (
  SELECT
    *,
    CASE
      WHEN REGEXP_CONTAINS(LOWER(board_name), r'\besc\b') THEN 'ESC'
      WHEN REGEXP_CONTAINS(LOWER(board_name), r'\besl\b') THEN 'ESL'
      WHEN REGEXP_CONTAINS(LOWER(board_name), r'\behl\b')
        OR REGEXP_CONTAINS(LOWER(board_name), r'eurohairlab') THEN 'EHL'
      ELSE NULL
    END AS business,
    TRIM(
  REGEXP_REPLACE(
    lower(board_name),
    r'(?i)\b(esc|esl|ehl|eurohairlab)\b',
    ''
  )
) AS location,
  ROW_NUMBER() OVER() AS booking_id
  FROM `euromedica-495509.raw.boards_calendar_ehl_esc_esl`

),


cekat_booking AS (
SELECT
  b.created_at,
  clean_msisdn(b.phone) AS phone,
  b.booking_date,
  b.board_name,
  CASE
    WHEN b.collection = 0 AND t.total_collection IS NOT NULL AND COUNT(transaction_id) OVER ( PARTITION BY transaction_id)  = 1 THEN t.total_collection
    ELSE b.collection
  END AS collection,
  b.collection as collection_cekat,
  t.total_collection as collection_erp,
  --COALESCE(NULLIF(b.visit, ''), d.visit) visit,
  b.visit,
  b.business,
  CAST(b.created_at AS DATE) AS date_clean,
  location,
  b.conv_status,
  ROW_NUMBER() OVER (
      PARTITION BY transaction_id
      ORDER BY DATE_DIFF(t.transaction_date, DATE(b.booking_date), DAY)
  ) AS transaction_rank, 
  COUNT(transaction_id) OVER (
      PARTITION BY transaction_id
  ) AS transaction_count,
  transaction_id
FROM booking b
LEFT JOIN fact_transaction t
  ON clean_msisdn(b.phone) = t.contact_no
 --AND t.transaction_date BETWEEN DATE(b.booking_date) AND DATE_ADD(DATE(b.booking_date), INTERVAL 7 DAY)
 AND DATE(b.booking_date) = transaction_date
 AND t.brand = b.business
 AND b.visit not in ('Cancel','No Show')
-- LEFT JOIN  `euromedica-495509.testing.book_data_esc_ehl_esl` d 
--   on clean_msisdn(b.phone) = clean_msisdn(d.phone)
--   and CAST(b.created_at AS DATE) = DATE(PARSE_DATETIME('%Y-%m-%d %H:%M:%S', d.created_at))
--   and b.business = d.brand
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY b.booking_id
    ORDER BY DATE_DIFF(t.transaction_date, DATE(b.booking_date), DAY)
) = 1
)


select 
  created_at,
  phone,
  booking_date,
  board_name,
  collection,
  --collection_cekat,
  --collection_erp,
  visit,
case 
    when collection >= 5000000 then 'New' 
    when collection < 5000000 and collection > 0 then 'Trial' 
    else conv_status end as conv_status,
  business,
  date_clean,
    CASE
      WHEN collection > 0 THEN 1
      WHEN visit = 'Show' THEN 1
      WHEN conv_status in ('New','Trial') then 1
    ELSE 0
  END AS visit_count,
  location
from cekat_booking
order by business, created_at
