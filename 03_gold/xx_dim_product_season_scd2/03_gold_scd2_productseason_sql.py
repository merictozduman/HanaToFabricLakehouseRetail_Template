
# GOLD LAYER – SCD TYPE 2 (OVERWRITE-REBUILD)
# Spark SQL ağırlıklı implementasyon
# Amaç: Ürün sezon değişimlerini tarihçeli (SCD Type 2) olarak saklamak
# Not: MERGE kullanılmaz


# 1) Günlük sezon delta datası (silver)
spark.sql("""
CREATE OR REPLACE TEMP VIEW season_delta AS
SELECT
    product_id,
    season_code
FROM silver.product_daily
""")

# 2) Mevcut aktif kayıtlar
spark.sql("""
CREATE OR REPLACE TEMP VIEW current_hist AS
SELECT *
FROM gold.dim_product_season_hist
WHERE is_current = true
""")

# 3) Kapatılacak kayıtlar (sezonu değişen ürünler)
spark.sql("""
CREATE OR REPLACE TEMP VIEW to_close AS
SELECT
    h.product_id,
    h.season_code,
    h.valid_from,
    date_sub(current_date(), 1) AS valid_to,
    false AS is_current,
    h.etl_insert_ts
FROM current_hist h
JOIN season_delta d
  ON h.product_id = d.product_id
WHERE h.season_code <> d.season_code
""")

# 4) Yeni açılacak kayıtlar
spark.sql("""
CREATE OR REPLACE TEMP VIEW new_open AS
SELECT
    d.product_id,
    d.season_code,
    current_date() AS valid_from,
    DATE '9999-12-31' AS valid_to,
    true AS is_current,
    current_timestamp() AS etl_insert_ts
FROM season_delta d
LEFT JOIN current_hist h
  ON d.product_id = h.product_id
WHERE h.product_id IS NULL
   OR h.season_code <> d.season_code
""")

# 5) Eski history’den korunacak kayıtlar
spark.sql("""
CREATE OR REPLACE TEMP VIEW keep_hist AS
SELECT h.*
FROM gold.dim_product_season_hist h
LEFT JOIN to_close c
  ON h.product_id = c.product_id
WHERE NOT (h.is_current = true AND c.product_id IS NOT NULL)
""")

# 6) Final history set
final_df = spark.sql("""
SELECT * FROM keep_hist
UNION ALL
SELECT * FROM to_close
UNION ALL
SELECT * FROM new_open
""")

# 7) OVERWRITE-REBUILD
(
    final_df.write
    .format("delta")
    .mode("overwrite")
    .save("gold.dim_product_season_hist")
)
