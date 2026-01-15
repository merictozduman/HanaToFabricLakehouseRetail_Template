
silver_df = spark.sql("""
SELECT
  m.MATNR  AS product_id,
  k.MAKTX  AS product_name,
  m.MTART  AS product_type,
  m.MATKL  AS product_group,
  t.WGBEZ  AS product_group_desc,
  m.MEINS  AS base_uom,
  m.ERSDA  AS created_date,
  m.LAEDA  AS last_change_date,
  current_timestamp() AS silver_load_ts
FROM delta.`bronze.sap_mara` m
LEFT JOIN delta.`bronze.sap_makt` k ON m.MATNR = k.MATNR
LEFT JOIN delta.`bronze.sap_mvke` v ON m.MATNR = v.MATNR
LEFT JOIN delta.`bronze.sap_t023` t ON m.MATKL = t.MATKL
""")

silver_df.write.mode("overwrite").format("delta").save("silver.product_daily")
