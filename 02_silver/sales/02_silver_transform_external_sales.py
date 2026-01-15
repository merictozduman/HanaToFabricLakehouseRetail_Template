
silver_df = spark.sql("""
SELECT
  h.VBELN        AS sales_doc,
  i.POSNR        AS sales_item,
  h.ERDAT        AS sales_date,
  h.VKORG        AS sales_org,
  h.KUNNR        AS customer_id,
  i.MATNR        AS product_id,
  i.WERKS        AS store_id,
  i.FKIMG        AS quantity,
  i.NETWR        AS net_amount
FROM delta.`bronze.sap_vbak` h
JOIN delta.`bronze.sap_vbap` i
  ON h.VBELN = i.VBELN
""")

silver_df.write.mode("overwrite").format("delta").save("silver.sales_daily")
