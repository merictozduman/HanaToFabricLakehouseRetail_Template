
from pyspark.sql.types import StructType, StructField, StringType, DateType
from pyspark.sql import functions as F
from datetime import date

today_str = date.today().strftime("%Y%m%d")

def ingest_csv_to_bronze(schema, source_csv_path, target_bronze_path, refined_matnr):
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
    )

    if refined_matnr:
        df = df.withColumn("MATNR", F.lpad(F.trim(F.col("MATNR")), 18, "0"))

    df = df.withColumn("ingest_ts", F.current_timestamp())

    df.write.mode("overwrite").format("delta").save(target_bronze_path)

mara_schema = StructType([
    StructField("MATNR", StringType(), True),
    StructField("MTART", StringType(), True),
    StructField("MATKL", StringType(), True),
    StructField("MEINS", StringType(), True),
    StructField("ERSDA", DateType(), True),
    StructField("LAEDA", DateType(), True),
])

makt_schema = StructType([
    StructField("MATNR", StringType(), True),
    StructField("SPRAS", StringType(), True),
    StructField("MAKTX", StringType(), True),
])

mvke_schema = StructType([
    StructField("MATNR", StringType(), True),
    StructField("VKORG", StringType(), True),
    StructField("VTWEG", StringType(), True),
])

t023_schema = StructType([
    StructField("MATKL", StringType(), True),
    StructField("WGBEZ", StringType(), True),
])

ingest_csv_to_bronze(
    mara_schema,
    f"Files/raw_data/daily/mara_{today_str}.csv",
    "bronze.sap_mara",
    True
)

ingest_csv_to_bronze(
    makt_schema,
    f"Files/raw_data/daily/makt_{today_str}.csv",
    "bronze.sap_makt",
    True
)

ingest_csv_to_bronze(
    mvke_schema,
    f"Files/raw_data/daily/mvke_{today_str}.csv",
    "bronze.sap_mvke",
    True
)

ingest_csv_to_bronze(
    t023_schema,
    f"Files/raw_data/daily/t023_{today_str}.csv",
    "bronze.sap_t023",
    False
)
