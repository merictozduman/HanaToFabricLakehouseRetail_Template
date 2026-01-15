
from pyspark.sql.types import StructType, StructField, StringType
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
        .option("mode", "PERMISSIVE")             # Hatalı satırlar job'u durdurmaz
        .option("columnNameOfCorruptRecord", "_corrupt_record")  # Bozuk satırın tamamı bu kolona yazılır
        .csv(source_csv_path)
        .withColumn("ingest_ts", F.current_timestamp())
    )

    df.write.mode("overwrite").format("delta").save(target_bronze_path)

# Schemas
t001w_schema = StructType([
    StructField("WERKS", StringType(), True),
    StructField("NAME1", StringType(), True),
    StructField("BWKEY", StringType(), True),
    StructField("BUKRS", StringType(), True),
    StructField("ORT01", StringType(), True),
    StructField("LAND1", StringType(), True),
])

t001k_schema = StructType([
    StructField("BWKEY", StringType(), True),
    StructField("BUKRS", StringType(), True),
])

t001_schema = StructType([
    StructField("BUKRS", StringType(), True),
    StructField("BUTXT", StringType(), True),
])

t005t_schema = StructType([
    StructField("LAND1", StringType(), True),
    StructField("LANDX", StringType(), True),
])

# Ingest calls
ingest_csv_to_bronze(
    t001w_schema,
    f"Files/raw_data/daily/t001w_{today_str}.csv",
    "bronze.sap_t001w"
)

ingest_csv_to_bronze(
    t001k_schema,
    f"Files/raw_data/daily/t001k_{today_str}.csv",
    "bronze.sap_t001k"
)

ingest_csv_to_bronze(
    t001_schema,
    f"Files/raw_data/daily/t001_{today_str}.csv",
    "bronze.sap_t001"
)

ingest_csv_to_bronze(
    t005t_schema,
    f"Files/raw_data/daily/t005t_{today_str}.csv",
    "bronze.sap_t005t"
)
