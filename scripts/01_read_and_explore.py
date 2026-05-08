from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("EcommerceExplore") \
    .master("local[*]") \
    .getOrCreate()

df = spark.read.csv(
    "data/raw/online_retail.csv",
    header=True,
    inferSchema=True
)

print("Schema:")
df.printSchema()

print("Sample rows:")
df.show(5, truncate=False)

print("Row count:", df.count())

spark.stop()
