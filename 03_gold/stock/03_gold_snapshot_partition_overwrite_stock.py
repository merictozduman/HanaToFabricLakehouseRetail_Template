
from pyspark.sql import functions as F
from datetime import date, timedelta

target_stock_date = (date.today() - timedelta(days=1)).strftime("%Y-%m-%d")
prev_stock_date = (date.today() - timedelta(days=2)).strftime("%Y-%m-%d")

spark.sql("""
CREATE TABLE IF NOT EXISTS gold.fact_stock
USING DELTA
LOCATION 'gold.fact_stock'
""")

delta_today = spark.read.format("delta").load("silver.stock_delta_daily")

try:
    prev_snapshot = spark.sql(f"""
        SELECT product_id, store_id, qty
        FROM gold.fact_stock
        WHERE stock_date = DATE('{prev_stock_date}')
    """)
    has_prev = True
except Exception:
    has_prev = False

if has_prev:
    final_df = (
        prev_snapshot.alias("p")
        .join(
            delta_today.select("product_id", "store_id", "qty").alias("d"),
            on=[F.col("p.product_id") == F.col("d.product_id"),
                F.col("p.store_id") == F.col("d.store_id")],
            how="full"
        )
        .select(
            F.coalesce(F.col("d.product_id"), F.col("p.product_id")).alias("product_id"),
            F.coalesce(F.col("d.store_id"), F.col("p.store_id")).alias("store_id"),
            F.coalesce(F.col("d.qty"), F.col("p.qty")).alias("qty")
        )
    )
else:
    final_df = delta_today.select("product_id", "store_id", "qty")

final_df = (
    final_df
    .withColumn("stock_date", F.to_date(F.lit(target_stock_date)))
    .withColumn("etl_insert_ts", F.current_timestamp())
)

(
    final_df.write
    .format("delta")
    .mode("overwrite")
    .option("replaceWhere", f"stock_date = '{target_stock_date}'")
    .partitionBy("stock_date")
    .save("gold.fact_stock")
)
