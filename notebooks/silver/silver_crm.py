from pyspark.sql.functions import (
    row_number, col, trim, when, to_date, current_timestamp, lit,
    substring, length, coalesce, abs
)
from pyspark.sql.window import Window

spark.sql("CREATE DATABASE IF NOT EXISTS silver")

# # Transformer cust_info
# print("=== Transformation Silver : cust_info ===")
# df_cust = spark.table("lakehouse_data.cust_info")

# df_cust = (
#     df_cust.withColumn("cst_id", trim(col("cst_id")))
#            .filter((col("cst_id").isNotNull()) & (col("cst_id") != ""))
# )

# window_spec = Window.partitionBy("cst_id").orderBy(col("_ingestion_date").desc())
# df_cust = df_cust.withColumn("rn", row_number().over(window_spec)) \
#                  .filter(col("rn") == 1) \
#                  .drop("rn")

# df_cust = (
#     df_cust.withColumn("cst_firstname", trim(col("cst_firstname")))
#            .withColumn("cst_lastname", trim(col("cst_lastname")))
#            .withColumn(
#                "cst_marital_status",
#                when(col("cst_marital_status") == "M", "Married")
#                .when(col("cst_marital_status") == "S", "Single")
#                .otherwise(col("cst_marital_status"))
#            )
#            .withColumn(
#                "cst_gndr",
#                when(col("cst_gndr") == "M", "Male")
#                .when(col("cst_gndr") == "F", "Female")
#                .otherwise(col("cst_gndr"))
#            )
#            .withColumn("cst_create_date", to_date(col("cst_create_date"), "yyyy-MM-dd"))
#            .withColumn("_processed_timestamp", current_timestamp())
# )

# # Écriture Delta dans Silver
# df_cust.write.format("delta") \
#        .mode("overwrite") \
#        .option("overwriteSchema", "true") \
#        .saveAsTable("silver.cust_info")
# print("Table silver.cust_info créée !")

# # Transformer prd_info
# print("=== Transformation Silver : prd_info ===")
# df_prd = spark.table("lakehouse_data.prd_info")

# df_prd = df_prd.withColumn(
#     "cat_id",
#     substring(col("prd_key"), 1, 5)
# ).withColumn(
#     "prd_key",
#     substring(col("prd_key"), 7, length(col("prd_key")))
# ).withColumn(
#     "prd_cost",
#     coalesce(col("prd_cost"), lit(0))
# ).withColumn(
#     "prd_line",
#     when(trim(col("prd_line")) == "M", "Mountain")
#     .when(trim(col("prd_line")) == "R", "Road")
#     .otherwise("Other")
# ).withColumn("_processed_timestamp", current_timestamp())

# df_prd.write.format("delta") \
#       .mode("overwrite") \
#       .option("overwriteSchema", "true") \
#       .saveAsTable("silver.prd_info")
# print("Table silver.prd_info créée !")

# Transformer sales_details
print("=== Transformation Silver : sales_details ===")
df_sales = spark.table("lakehouse_data.sales_details")

# Nettoyage & conversion des dates (order / ship / due)
df_sales = df_sales.withColumn(
    "sls_order_dt",
    when(
        (col("sls_order_dt").isNull()) | (col("sls_order_dt") == 0) | (length(col("sls_order_dt").cast("string")) != 8),
        None
    ).otherwise(to_date(col("sls_order_dt").cast("string"), "yyyyMMdd"))
).withColumn(
    "sls_ship_dt",
    when(
        (col("sls_ship_dt").isNull()) | (col("sls_ship_dt") == 0) | (length(col("sls_ship_dt").cast("string")) != 8),
        None
    ).otherwise(to_date(col("sls_ship_dt").cast("string"), "yyyyMMdd"))
).withColumn(
    "sls_due_dt",
    when(
        (col("sls_due_dt").isNull()) | (col("sls_due_dt") == 0) | (length(col("sls_due_dt").cast("string")) != 8),
        None
    ).otherwise(to_date(col("sls_due_dt").cast("string"), "yyyyMMdd"))
).withColumn("_processed_timestamp", current_timestamp())

# Réécriture des montants si nécessaire
df_sales = df_sales.withColumn(
    "sls_sales",
    when(
        (col("sls_sales").isNull()) |
        (col("sls_sales") <= 0) |
        (col("sls_sales") != col("sls_quantity") * abs(col("sls_price"))),
        col("sls_quantity") * abs(col("sls_price"))
    ).otherwise(col("sls_sales"))
).withColumn(
    "sls_price",
    when(
        (col("sls_price").isNull()) | (col("sls_price") <= 0),
        col("sls_sales") / when(col("sls_quantity") != 0, col("sls_quantity"))
    ).otherwise(col("sls_price"))
)

# Écriture Silver en Delta Table
df_sales.write.format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable("silver.sales_details")

print("Table silver.sales_details créée !")
