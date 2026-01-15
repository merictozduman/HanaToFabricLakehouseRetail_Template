
from pyspark.sql import functions as F

df = (
    spark.read
    .format("delta")
    .load("silver.sales_daily")
    .withColumn("load_date", F.current_date())
    .withColumn("etl_insert_ts", F.current_timestamp())
)

(
    df.write
    .format("delta")
    .mode("append")
    .partitionBy("load_date")
    .save("gold.fact_sales")
)
