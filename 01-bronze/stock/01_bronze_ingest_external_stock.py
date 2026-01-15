
from pyspark.sql.types import StructType, StructField, StringType, DecimalType
from pyspark.sql import functions as F
from datetime import date

today_str = date.today().strftime("%Y%m%d")

def ingest_csv_to_bronze(schema, source_csv_path, target_bronze_path, refined_matnr):
    df = (
        spark.read
        .schema(schema)                          # CSV kolon tipleri sabitlenir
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

mard_schema = StructType([
    StructField("MATNR", StringType(), True),
    StructField("WERKS", StringType(), True),
    StructField("LABST", DecimalType(18,3), True),
])

ingest_csv_to_bronze(
    schema=mard_schema,
    source_csv_path=f"Files/raw_data/daily/mard_{today_str}.csv",
    target_bronze_path="bronze.sap_mard",
    refined_matnr=True
)
