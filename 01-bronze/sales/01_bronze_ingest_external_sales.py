
from pyspark.sql.types import StructType, StructField, StringType, DateType, DecimalType
from pyspark.sql import functions as F
from datetime import date

today_str = date.today().strftime("%Y%m%d")

def ingest_csv_to_bronze(schema, source_csv_path, target_bronze_path):
    df = (
        spark.read
        .schema(schema)
        .option("header", "true")
        .option("delimiter", ";")
        .option("quote", '"')
        .option("escape", '"')
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .csv(source_csv_path)
        .withColumn("ingest_ts", F.current_timestamp())
    )
    df.write.mode("overwrite").format("delta").save(target_bronze_path)

vbak_schema = StructType([
    StructField("VBELN", StringType(), True),
    StructField("ERDAT", DateType(), True),
    StructField("VKORG", StringType(), True),
    StructField("KUNNR", StringType(), True),
])

vbap_schema = StructType([
    StructField("VBELN", StringType(), True),
    StructField("POSNR", StringType(), True),
    StructField("MATNR", StringType(), True),   # product_id
    StructField("WERKS", StringType(), True),   # store_id
    StructField("FKIMG", DecimalType(15,3), True),
    StructField("NETWR", DecimalType(15,2), True),
])

ingest_csv_to_bronze(
    vbak_schema,
    f"Files/raw_data/daily/vbak_{today_str}.csv",
    "bronze.sap_vbak"
)

ingest_csv_to_bronze(
    vbap_schema,
    f"Files/raw_data/daily/vbap_{today_str}.csv",
    "bronze.sap_vbap"
)
