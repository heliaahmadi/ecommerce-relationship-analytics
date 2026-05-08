from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count as spark_count

spark = SparkSession.builder \
    .appName("EcommerceRelationships") \
    .master("local[*]") \
    .getOrCreate()


df = spark.read.parquet("data/processed/transformed_transactions")

# Customer → Product
customer_bought_product = df.select(
    col("CustomerID").cast("string").alias("customer_id"),
    col("StockCode").cast("string").alias("product_id")
).dropDuplicates()

# Order → Product
order_contains_product = df.select(
    col("InvoiceNo").cast("string").alias("order_id"),
    col("StockCode").cast("string").alias("product_id"),
    col("Quantity").alias("quantity"),
    col("UnitPrice").alias("unit_price"),
    col("total_price").alias("total_price")
)

# Customer → Order
customer_placed_order = df.select(
    col("CustomerID").cast("string").alias("customer_id"),
    col("InvoiceNo").cast("string").alias("order_id")
).dropDuplicates()

# Product co-purchase
a = df.select(
    col("InvoiceNo").alias("invoice_a"),
    col("StockCode").cast("string").alias("product_1")
)

b = df.select(
    col("InvoiceNo").alias("invoice_b"),
    col("StockCode").cast("string").alias("product_2")
)

co_purchase = a.join(
    b,
    (col("invoice_a") == col("invoice_b")) & (col("product_1") < col("product_2")),
    "inner"
).groupBy("product_1", "product_2").agg(
    spark_count("*").alias("times_bought_together")
)

customer_bought_product.write.mode("overwrite").csv("data/processed/customer_bought_product", header=True)
order_contains_product.write.mode("overwrite").csv("data/processed/order_contains_product", header=True)
customer_placed_order.write.mode("overwrite").csv("data/processed/customer_placed_order", header=True)
co_purchase.write.mode("overwrite").csv("data/processed/co_purchase", header=True)

print("customer_bought_product:", customer_bought_product.count())
print("order_contains_product:", order_contains_product.count())
print("customer_placed_order:", customer_placed_order.count())
print("co_purchase:", co_purchase.count())

spark.stop()
