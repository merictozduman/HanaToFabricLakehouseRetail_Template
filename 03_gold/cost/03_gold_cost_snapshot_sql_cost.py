
from pyspark.sql import functions as F
from datetime import date, timedelta

target_cost_date = (date.today() - timedelta(days=1)).strftime("%Y-%m-%d")
prev_cost_date   = (date.today() - timedelta(days=2)).strftime("%Y-%m-%d")

# GOLD tablo
spark.sql("""
CREATE TABLE IF NOT EXISTS gold.fact_product_cost (
    plant_id    STRING,
    product_id  STRING,
    cost_amount DECIMAL(18,4),
    currency    STRING,
    cost_date   DATE,
    etl_insert_ts TIMESTAMP
)
USING DELTA
LOCATION 'gold.fact_product_cost'
""")

# Bugünkü delta
spark.sql("""
CREATE OR REPLACE TEMP VIEW cost_delta AS
SELECT plant_id, product_id, cost_amount, currency
FROM delta.`silver.product_cost_delta_daily`
""")

# Önceki gün snapshot (varsa)
try:
    spark.sql(f"""
    CREATE OR REPLACE TEMP VIEW prev_snapshot AS
    SELECT plant_id, product_id, cost_amount, currency
    FROM gold.fact_product_cost
    WHERE cost_date = DATE('{prev_cost_date}')
    """)
    has_prev = True
except Exception:
    has_prev = False

if has_prev:
    final_df = spark.sql(f"""
    SELECT
        COALESCE(d.plant_id, p.plant_id)   AS plant_id,
        COALESCE(d.product_id, p.product_id) AS product_id,
        COALESCE(d.cost_amount, p.cost_amount) AS cost_amount,
        COALESCE(d.currency, p.currency)   AS currency
    FROM prev_snapshot p
    FULL JOIN cost_delta d
      ON p.plant_id = d.plant_id
     AND p.product_id = d.product_id
    """)
else:
    final_df = spark.sql("""
    SELECT plant_id, product_id, cost_amount, currency
    FROM cost_delta
    """)

final_df = (
    final_df
    .withColumn("cost_date", F.to_date(F.lit(target_cost_date)))
    .withColumn("etl_insert_ts", F.current_timestamp())
)

(
    final_df.write
    .format("delta")
    .mode("overwrite")
    .option("replaceWhere", f"cost_date = '{target_cost_date}'")
    .partitionBy("cost_date")
    .save("gold.fact_product_cost")
)
