
silver_df = spark.sql("""
SELECT
  w.WERKS     AS store_id,
  w.NAME1     AS store_name,
  w.BUKRS     AS company_code,
  c.BUTXT     AS company_name,
  w.BWKEY     AS valuation_area,
  w.ORT01     AS city,
  w.LAND1     AS country_code,
  t.LANDX     AS country_name,
  current_timestamp() AS silver_load_ts
FROM delta.`bronze.sap_t001w` w
LEFT JOIN delta.`bronze.sap_t001`  c ON w.BUKRS = c.BUKRS
LEFT JOIN delta.`bronze.sap_t005t` t ON w.LAND1 = t.LAND1
""")

silver_df.write.mode("overwrite").format("delta").save("silver.store_daily")
