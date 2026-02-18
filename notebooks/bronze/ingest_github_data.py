from datetime import datetime
from pyspark.sql.functions import lit
import requests
import pandas as pd
from io import StringIO


ingestion_date = datetime.today().strftime("%Y-%m-%d")

spark.sql("CREATE DATABASE IF NOT EXISTS lakehouse_data")


sources = [
    # CRM
    ("cust_info", "https://raw.githubusercontent.com/Ousseynou03/datasets/main/source_crm/cust_info.csv"),
    ("prd_info",    "https://raw.githubusercontent.com/Ousseynou03/datasets/main/source_crm/prd_info.csv"),
    ("sales_details",  "https://raw.githubusercontent.com/Ousseynou03/datasets/main/source_crm/sales_details.csv"),
    
    # ERP
    ("CUST_AZ12",  "https://raw.githubusercontent.com/Ousseynou03/datasets/main/source_erp/CUST_AZ12.csv"),
    ("LOC_A101", "https://raw.githubusercontent.com/Ousseynou03/datasets/main/source_erp/LOC_A101.csv"),
    ("PX_CAT_G1V2", "https://raw.githubusercontent.com/Ousseynou03/datasets/main/source_erp/PX_CAT_G1V2.csv"),
]


def ingest_csv_to_delta(table_name, url):
    r = requests.get(url)
    if r.status_code != 200:
        print(f"Impossible de télécharger {url}")
        return
    
    # Lire dans un DataFrame Pandas puis Spark
    pdf = pd.read_csv(StringIO(r.text))
    df = spark.createDataFrame(pdf)
    
    # Ajouter colonnes de traçabilité
    df = df.withColumn("_source_file", lit(url.split("/")[-1])) \
           .withColumn("_ingestion_date", lit(ingestion_date))
    
    # Écrire en Delta dans lakehouse_data
    df.write.format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(f"lakehouse_data.{table_name}")
    
    print(f"✅ Table lakehouse_data.{table_name} créée avec succès !")

for table_name, url in sources:
    ingest_csv_to_delta(table_name, url)
