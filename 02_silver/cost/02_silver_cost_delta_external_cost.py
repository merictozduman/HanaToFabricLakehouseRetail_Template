
from pyspark.sql import functions as F
from datetime import date, timedelta

# İş kuralı: Bugün gelen dosya "dünün maliyetleri"dir
cost_date = (date.today() - timedelta(days=1)).strftime("%Y-%m-%d")

silver_df = spark.sql("""
SELECT
    plant_id,
    product_id,
    cost_amount,
    currency
FROM delta.`bronze.sap_product_cost`
""")

silver_df = (
    silver_df
    .withColumn("cost_date", F.to_date(F.lit(cost_date)))
    .withColumn("silver_load_ts", F.current_timestamp())
)

silver_df.write.mode("overwrite").format("delta").save("silver.product_cost_delta_daily")
