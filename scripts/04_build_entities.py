from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("EcommerceEntities") \
    .master("local[*]") \
    .getOrCreate()

df = spark.read.parquet("data/processed/cleaned_transactions")

customers = df.select(
    col("CustomerID").cast("string").alias("customer_id"),
    col("Country").alias("country")
).dropDuplicates(["customer_id"])

products = df.select(
    col("StockCode").cast("string").alias("product_id"),
    col("Description").alias("description")
).dropDuplicates(["product_id"])

orders = df.select(
    col("InvoiceNo").cast("string").alias("order_id"),
    col("CustomerID").cast("string").alias("customer_id"),
    col("InvoiceDate").alias("invoice_date")
).dropDuplicates(["order_id"])

customers.write.mode("overwrite").csv("data/processed/customers", header=True)
products.write.mode("overwrite").csv("data/processed/products", header=True)
orders.write.mode("overwrite").csv("data/processed/orders", header=True)

print("Customers:", customers.count())
print("Products:", products.count())
print("Orders:", orders.count())

spark.stop()
