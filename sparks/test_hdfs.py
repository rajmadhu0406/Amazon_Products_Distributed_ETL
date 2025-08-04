from pyspark.sql import SparkSession

host_ip = "192.168.0.87"

hdfs_host = "namenode"
hdfs_port = 9000
file_name = "Appliances.jsonl"
file_path = f"hdfs://{hdfs_host}:{hdfs_port}/raw/{file_name}"


# Create Spark session
spark = SparkSession.builder \
    .appName("Check HDFS Access") \
    .getOrCreate()

try:
    # Use DROPMALFORMED to handle any bad JSON lines
    df = spark.read \
        .option("mode", "DROPMALFORMED") \
        .json(file_path)

    # The count() action will force Spark to process the entire file
    print(f"Total number of records: {df.count()}")
    df.show(5)

    print("✅ Successfully accessed HDFS and read data.")
except Exception as e:
    print("❌ Failed to read from HDFS.")
    print(e)

spark.stop()