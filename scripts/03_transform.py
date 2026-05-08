from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("EcommerceTransform") \
    .master("local[*]") \
    .getOrCreate()

df = spark.read.parquet("data/processed/cleaned_transactions")

df_transformed = df.withColumn(
    "total_price",
    col("Quantity") * col("UnitPrice")
)

df_transformed = df_transformed.select(
    "InvoiceNo",
    "StockCode",
    "CustomerID",
    "Quantity",
    "UnitPrice",
    "total_price",
    "Country",
    "InvoiceDate"
)

df_transformed.write.mode("overwrite").parquet("data/processed/transformed_transactions")

print("Transformation complete")

spark.stop()
