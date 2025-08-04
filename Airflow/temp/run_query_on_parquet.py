from pyspark.sql import SparkSession

# Initialize Spark session
spark = SparkSession.builder \
    .appName("Query Parquet Data") \
    .getOrCreate()

# Path to your parquet file in HDFS
parquet_path = "hdfs://namenode:9000/processed/Toys_and_Games.parquet"

# Load parquet data
df = spark.read.parquet(parquet_path)

# Show schema
df.printSchema()

# Show first 10 rows
df.show(10, truncate=False)

# Example Query 1: Filter rows with price > 100
df.filter(df.price > 100).show(10, truncate=False)

# Example Query 2: Count number of records per main_category
df.groupBy("main_category").count().show()

# Example Query 3: Select specific columns and sort by average_rating descending
df.select("title", "average_rating", "price").orderBy(df.average_rating.desc()).show(10, truncate=False)

# Stop Spark session
spark.stop()
