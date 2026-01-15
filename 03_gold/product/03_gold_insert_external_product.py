
spark.sql("""
CREATE TABLE IF NOT EXISTS gold.dim_product
USING DELTA
LOCATION 'gold.dim_product'
""")

spark.sql("""
INSERT INTO gold.dim_product
SELECT
  s.product_id,
  s.product_name,
  s.product_type,
  s.product_group,
  s.product_group_desc,
  s.base_uom,
  s.created_date,
  current_date()      AS first_seen_date,
  current_timestamp() AS etl_insert_ts
FROM delta.`silver.product_daily` s
LEFT ANTI JOIN delta.`gold.dim_product` g
  ON s.product_id = g.product_id
""")
