from pyspark.sql.functions import col, when, upper, trim, regexp_replace, current_date, current_timestamp
from pyspark.sql import DataFrame

# =========================
# Transformation Silver : cust_az12
# =========================
df_cust_az12 = spark.table("lakehouse_data.CUST_AZ12")

# Normalisation des IDs client (cid)
df_cust_az12 = df_cust_az12.withColumn(
    "cid",
    when(col("cid").startswith("NAS"), col("cid").substr(4, 1000))
    .otherwise(col("cid"))
)

# Gestion des dates de naissance futures
df_cust_az12 = df_cust_az12.withColumn(
    "bdate",
    when(col("bdate") > current_date(), None)
    .otherwise(col("bdate"))
)

# Normalisation du genre
df_cust_az12 = df_cust_az12.withColumn(
    "gen",
    when(upper(trim(col("gen"))).isin("F", "FEMALE"), "Female")
    .when(upper(trim(col("gen"))).isin("M", "MALE"), "Male")
    .otherwise("n/a")
)

# Ajout métadonnée Silver
df_cust_az12 = df_cust_az12.withColumn("_processed_timestamp", current_timestamp())

# Écriture Silver en Delta
df_cust_az12.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("silver.cust_az12")
print("✅ Table silver.cust_az12 créée !")

# =========================
# Transformation Silver : loc_a101
# =========================
df_loc_a101 = spark.table("lakehouse_data.LOC_A101")

# Nettoyage IDs client (cid)
df_loc_a101 = df_loc_a101.withColumn("cid", regexp_replace(col("cid"), "-", ""))

# Normalisation des codes pays
df_loc_a101 = df_loc_a101.withColumn(
    "cntry",
    when(trim(col("cntry")) == "DE", "Germany")
    .when(trim(col("cntry")).isin("US", "USA"), "United States")
    .when((trim(col("cntry")) == "") | col("cntry").isNull(), "n/a")
    .otherwise(trim(col("cntry")))
)

# Ajout métadonnée Silver
df_loc_a101 = df_loc_a101.withColumn("_processed_timestamp", current_timestamp())

# Écriture Silver en Delta
df_loc_a101.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("silver.loc_a101")
print("✅ Table silver.loc_a101 créée !")

# =========================
# Transformation Silver : px_cat_g1v2
# =========================
df_px_cat = spark.table("lakehouse_data.PX_CAT_G1V2")

# Ajout métadonnée Silver
df_px_cat = df_px_cat.withColumn("_processed_timestamp", current_timestamp())

# Écriture Silver en Delta
df_px_cat.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("silver.px_cat_g1v2")
print("✅ Table silver.px_cat_g1v2 créée !")
