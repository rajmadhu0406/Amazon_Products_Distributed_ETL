import json
from pyspark.sql import SparkSession
from pyspark.sql.types import *


# Initialize Spark session
spark = SparkSession.builder \
    .appName("Filter and Convert JSONL to Parquet") \
    .getOrCreate()

file_name = "Appliances.jsonl"
output_file_name = "Appliances_processed"
parent_category = "Appliances"

input_path = f"hdfs://namenode:9000/raw/{file_name}"
output_path = f"hdfs://namenode:9000/processed/{parent_category}.parquet"

required_fields = ["main_category", "title", "average_rating", "rating_number", "price", "store", "categories", "parent_asin", "bought_together"]

# Read lines from HDFS as Spark DataFrame
raw_df = spark.read.text(input_path)

valid_records = []

# Process each line
for line_num, row in enumerate(raw_df.collect(), 1):
    line = row.value
    try:
        obj = json.loads(line)

        if not all(field in obj for field in required_fields):
            continue

        if len(set(obj.keys())) != len(obj.keys()):
            continue

        filtered_obj = {field: obj[field] for field in required_fields}
        filtered_obj["parent_category"] = parent_category
        valid_records.append(filtered_obj)

    except Exception as e:
        print(f"⚠️ Skipping line {line_num} due to error: {e}")
        continue


schema = StructType([
    StructField("main_category", StringType(), True),
    StructField("title", StringType(), True),
    StructField("average_rating", DoubleType(), True),
    StructField("rating_number", IntegerType(), True),
    StructField("price", DoubleType(), True),
    StructField("store", StringType(), True),
    StructField("categories", ArrayType(StringType()), True),
    StructField("parent_asin", StringType(), True),
    StructField("bought_together", ArrayType(StringType()), True),
    StructField("parent_category", StringType(), True),
])


if valid_records:
    df = spark.createDataFrame(valid_records, schema=schema)
    
    df.write \
      .mode("overwrite") \
      .partitionBy("parent_category") \
      .parquet(output_path)

    print(f"✅ Successfully wrote {len(valid_records)} records to Parquet at {output_path}")
else:
    print("❌ No valid JSON objects found.")

spark.stop()
