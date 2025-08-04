# DAG exhibiting task flow paradigm in airflow 2.0
# https://airflow.apache.org/docs/apache-airflow/2.0.2/tutorial_taskflow_api.html
# Modified for HDFS + Spark processing use case

import os
import sys
import subprocess
import json
from datetime import datetime
from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.models.param import Param
from airflow.operators.python import get_current_context

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2023, 1, 1),
    'retries': 0,
}

@dag(schedule_interval=None, default_args=default_args, catchup=False, tags=['hdfs', 'spark'], params={
        "local_path": Param(
            "/usr/local/airflow/temp", # Default value
            type="string",
            title="Local File Path",
            description="Absolute path to the file to be uploaded from the Airflow container."
        ),
        "parent_category": Param(
            "SampleCategory", # Default value
            type="string",
            title="Parent Category",
            description="The parent category to be used for partitioning in Spark."
        )
    })
def hdfs_upload_and_process():

    @task()
    def setup_hdfs():
        dirs = ["/processed/", "/raw/"]
        for d in dirs:
            mkdir_cmd = ["docker", "exec", "namenode", "hdfs", "dfs", "-mkdir", "-p", d]
            subprocess.run(mkdir_cmd, check=False)
            print(f"✅ Created (or already existed): {d}")
        
        chown_cmd = [
            "docker", "exec", "namenode", "hdfs", "dfs", "-chown", "-R", "spark:supergroup", "/processed/"
        ]
        subprocess.run(chown_cmd, check=False)
        print("✅ Changed ownership of /processed/ to spark:supergroup")

    @task()
    def upload_file_to_hdfs():
        # local_path = Variable.get("local_file_path")  # Set this in Airflow UI
        context = get_current_context()
        local_path = context["params"]["local_path"]
        hdfs_path = "/raw/"

        if not os.path.isfile(local_path):
            raise FileNotFoundError(f"❌ File not found: {local_path}")

        file_name = os.path.basename(local_path)
        container_path = f"/tmp/{file_name}"

        print(f"📦 Copying {local_path} to namenode container...")
        subprocess.run(["docker", "cp", local_path, f"namenode:{container_path}"], check=True)

        # First try to remove the file (ignore failure if not exist)
        subprocess.run([
            "docker", "exec", "namenode",
            "hdfs", "dfs", "-rm", "-f", container_path, os.path.join(hdfs_path, file_name)
        ], check=False)

        print(f"🚀 Putting file into HDFS at {hdfs_path}{file_name}...")
        subprocess.run(["docker", "exec", "namenode", "hdfs", "dfs", "-mkdir", "-p", hdfs_path], check=False)
        subprocess.run([
            "docker", "exec", "namenode", "hdfs", "dfs", "-put", "-f",
            container_path, os.path.join(hdfs_path, file_name)
        ], check=True)

        print(f"🧹 Deleting temp file from container...")
        subprocess.run(["docker", "exec", "namenode", "rm", "-f", container_path], check=True)

        return file_name

    @task()
    def run_spark_job(file_name: str):
        # parent_category = Variable.get("parent_category")   # e.g., Appliances.jsonl -> Appliances
        context = get_current_context()
        parent_category = context["params"]["parent_category"]
        spark_script = f"""
from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql.functions import lit
import json

spark = SparkSession.builder.appName("JSONL to Parquet").getOrCreate()
input_path = "hdfs://namenode:9000/raw/{file_name}"
output_path = "hdfs://namenode:9000/processed/{parent_category}.parquet"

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
    df = df.withColumn("parent_category", lit("{parent_category}"))

    # Count valid records and log the result
    valid_records_count = df.count()
    print(f"✅ {{valid_records_count}} records successfully loaded and processed.")

    # Write the processed DataFrame to Parquet, partitioned by 'parent_category'
    df.write.mode("overwrite").partitionBy("parent_category").parquet(output_path)
    
    print(f"✅ DataFrame written to {{output_path}}")

except Exception as e:
    print(f"❌ An error occurred during Spark job execution: {{e}}")
    raise # Re-raise the exception to fail the task in Airflow

spark.stop()
"""

        # Save the above script temporarily to a file
        with open("/usr/local/airflow/temp/convert_to_parquet_spark_job.py", "w") as f:
            f.write(spark_script)

        subprocess.run(["docker", "cp", "/usr/local/airflow/temp/convert_to_parquet_spark_job.py", "spark-master:/opt/convert_to_parquet_spark_job.py"], check=True)

        #/opt/bitnami/spark/bin/spark-submit --master spark://spark-master:7077 --executor-memory 2g  /tmp/test_hdfs.py
        # subprocess.run([
        #     "docker", "exec", "spark-master", "spark-submit", "--master", "local[*]", "/opt/convert_to_parquet_spark_job.py"
        # ], check=True)

        # subprocess.run([
        #     "docker", "exec", "spark-master",
        #     "/opt/bitnami/spark/bin/spark-submit",
        #     "--master", "spark://spark-master:7077",
        #     "--executor-memory", "2g",
        #     "/opt/convert_to_parquet_spark_job.py"
        # ], check=True)

        # We modify this part to capture the output for better debugging
        try:
            # Use capture_output=True to get stdout and stderr
            result = subprocess.run([
                "docker", "exec", "spark-master",
                "/opt/bitnami/spark/bin/spark-submit",
                "--master", "spark://spark-master:7077",
                "--executor-memory", "2g",
                "/opt/convert_to_parquet_spark_job.py"
            ], check=True, capture_output=True, text=True)
            print("✅ Spark job submitted successfully.")
            print("--- Spark STDOUT ---")
            print(result.stdout)
            print("--------------------")
        except subprocess.CalledProcessError as e:
            # If the command fails, print the stdout and stderr for debugging
            print("❌ Spark job failed.")
            print("--- Spark STDOUT ---")
            print(e.stdout)
            print("--- Spark STDERR ---")
            print(e.stderr)
            print("--------------------")
            raise # Re-raise the exception so Airflow marks the task as failed


    # Access runtime parameters from context
    # from airflow.operators.python import get_current_context
    # context = get_current_context()
    # local_path = context["params"]["local_path"]
    # parent_category = context["params"]["parent_category"]

    # DAG task flow
    setup = setup_hdfs()
    uploaded = upload_file_to_hdfs()
    run_spark_job(uploaded)

    # Task chaining
    # setup = setup_hdfs()
    # uploaded_file = upload_file_to_hdfs(local_path=params['local_path'])
    # run_spark_job(uploaded_file, parent_category=params['parent_category'])

hdfs_upload_and_process = hdfs_upload_and_process()
