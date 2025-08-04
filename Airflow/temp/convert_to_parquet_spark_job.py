
from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql.functions import lit
import json

spark = SparkSession.builder.appName("JSONL to Parquet").getOrCreate()
input_path = "hdfs://namenode:9000/raw/Video_Games.jsonl"
output_path = "hdfs://namenode:9000/processed/Video_Games.parquet"

# Define the schema to enforce data types
schema = StructType([
    StructField("main_category", StringType(), True),
    StructField("title", StringType(), True),
    StructField("average_rating", DoubleType(), True),
    StructField("rating_number", IntegerType(), True),
    StructField("price", DoubleType(), True),
    StructField("store", StringType(), True),
    StructField("categories", ArrayType(StringType()), True),
    StructField("parent_asin", StringType(), True),
    StructField("bought_together", ArrayType(StringType()), True)
])

try:
    # Read the JSONL file as a DataFrame. Spark handles this efficiently in a distributed way.
    df = spark.read.json(input_path, schema=schema, multiLine=False)

    # Add the 'parent_category' column to the DataFrame
    df = df.withColumn("parent_category", lit("Video_Games"))

    # Count valid records and log the result
    valid_records_count = df.count()
    print(f"✅ {valid_records_count} records successfully loaded and processed.")

    # Write the processed DataFrame to Parquet, partitioned by 'parent_category'
    df.write.mode("overwrite").partitionBy("parent_category").parquet(output_path)
    
    print(f"✅ DataFrame written to {output_path}")

except Exception as e:
    print(f"❌ An error occurred during Spark job execution: {e}")
    raise # Re-raise the exception to fail the task in Airflow

spark.stop()
