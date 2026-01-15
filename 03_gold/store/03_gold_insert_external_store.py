
spark.sql("""
CREATE TABLE IF NOT EXISTS gold.dim_store
USING DELTA
LOCATION 'gold.dim_store'
""")

spark.sql("""
INSERT INTO gold.dim_store
SELECT
  s.store_id,
  s.store_name,
  s.company_code,
  s.company_name,
  s.valuation_area,
  s.city,
  s.country_code,
  s.country_name,
  current_date()      AS first_seen_date,
  current_timestamp() AS etl_insert_ts
FROM delta.`silver.store_daily` s
LEFT ANTI JOIN delta.`gold.dim_store` g
  ON s.store_id = g.store_id
""")
