
from pyspark.sql import functions as F
from datetime import date, timedelta

stock_date = (date.today() - timedelta(days=1)).strftime("%Y-%m-%d")

silver_df = spark.sql("""
SELECT
  MATNR AS product_id,
  WERKS AS store_id,
  LABST AS qty
FROM delta.`bronze.sap_mard`
""")

silver_df = (
    silver_df
    .withColumn("stock_date", F.to_date(F.lit(stock_date)))
    .withColumn("silver_load_ts", F.current_timestamp())
)

silver_df.write.mode("overwrite").format("delta").save("silver.stock_delta_daily")
