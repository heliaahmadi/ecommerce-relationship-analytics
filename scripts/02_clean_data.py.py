from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim

spark = SparkSession.builder \
    .appName("EcommerceClean") \
    .master("local[*]") \
    .getOrCreate()

df = spark.read.csv(
    "data/raw/online_retail.csv",
    header=True,
    inferSchema=True
)

print("Row count before cleaning:", df.count())

df_clean = df.filter(col("CustomerID").isNotNull()) \
             .filter(col("Quantity") > 0) \
             .filter(col("UnitPrice") > 0) \
             .filter(col("StockCode").isNotNull()) \
             .filter(col("InvoiceNo").isNotNull())

df_clean = df_clean.withColumn("Description", trim(col("Description")))

print("Row count after cleaning:", df_clean.count())

df_clean.write.mode("overwrite").parquet("data/processed/cleaned_transactions")

spark.stop()
