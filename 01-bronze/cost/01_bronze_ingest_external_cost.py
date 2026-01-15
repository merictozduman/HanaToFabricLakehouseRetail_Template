
from pyspark.sql.types import StructType, StructField, StringType, DecimalType
from pyspark.sql import functions as F
from datetime import date

today_str = date.today().strftime("%Y%m%d")

def ingest_csv_to_bronze(schema, source_csv_path, target_bronze_path):
    df = (
        spark.read
        .schema(schema)
        .option("header", "true")                # İlk satır kolon isimlerini içerir
        .option("delimiter", ";")                # Alan ayırıcı karakter
        .option("quote", '"')                    # Metin alanlarını saran karakter
        .option("escape", '"')                   # Metin içindeki kaçış karakteri
        .option("mode", "PERMISSIVE")            # Hatalı satırlar job'u durdurmaz
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .csv(source_csv_path)
    )

    df = (
        df.withColumn("product_id", F.lpad(F.trim(F.col("product_id")), 18, "0"))
          .withColumn("ingest_ts", F.current_timestamp())
    )

    df.write.mode("overwrite").format("delta").save(target_bronze_path)

cost_schema = StructType([
    StructField("plant_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("cost_amount", DecimalType(18,4), True),
    StructField("currency", StringType(), True),
])

ingest_csv_to_bronze(
    schema=cost_schema,
    source_csv_path=f"Files/raw_data/daily/product_cost_delta_{today_str}.csv",
    target_bronze_path="bronze.sap_product_cost"
)
