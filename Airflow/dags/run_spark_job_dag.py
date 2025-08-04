# DAG for executing an external Spark Python script with runtime parameters
# This DAG demonstrates how to dynamically run a Spark job provided as a file.

import os
import sys
import subprocess
import json
from datetime import datetime

# Imports for the TaskFlow API and parameter handling
from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2023, 1, 1),
    'retries': 0,
}

# Define the DAG with a parameter for the Spark script file itself.
@dag(
    schedule_interval=None, 
    default_args=default_args, 
    catchup=False, 
    tags=['hdfs', 'spark', 'dynamic-spark'], 
    params={
        "spark_py_file_path": Param(
            "/usr/local/airflow/temp/my_spark_job.py", # Default value
            type="string",
            title="Spark Python Script Path",
            description="Absolute path to the Spark Python script file in the Airflow container."
        ),
        "parent_category": Param(
            "DefaultCategory", # Default value
            type="string",
            title="Parent Category",
            description="The parent category to be used for partitioning in the Spark job."
        )
    }
)
def execute_external_spark_job():

    @task()
    def setup_hdfs():
        """
        Creates the necessary /processed and /raw directories in HDFS.
        This task is idempotent and will not fail if the directories already exist.
        """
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
    def run_spark_job():
        """
        Copies the external Spark job file to the Spark master container and executes it
        with spark-submit, passing necessary arguments.
        """
        context = get_current_context()
        spark_py_file_path = context["params"]["spark_py_file_path"]
        parent_category = context["params"]["parent_category"]

        # Ensure the Spark script file exists
        if not os.path.isfile(spark_py_file_path):
            raise FileNotFoundError(f"❌ Spark script file not found: {spark_py_file_path}")

        # Define the path where the script will reside on the Spark master container
        remote_script_path = f"/opt/{os.path.basename(spark_py_file_path)}"
        
        print(f"📦 Copying Spark script from {spark_py_file_path} to spark-master:{remote_script_path}...")
        subprocess.run(["docker", "cp", spark_py_file_path, f"spark-master:{remote_script_path}"], check=True)

        print("Submitting Spark job...")
        
        try:
            # Construct the spark-submit command
            spark_submit_command = [
                "docker", "exec", "spark-master",
                "/opt/bitnami/spark/bin/spark-submit",
                "--master", "spark://spark-master:7077",
                "--executor-memory", "2g",
                remote_script_path
            ]
            
            # Use capture_output=True to get stdout and stderr for better debugging
            result = subprocess.run(spark_submit_command, check=True, capture_output=True, text=True)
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

    # Define the workflow
    setup = setup_hdfs()
    spark_job_instance = run_spark_job()

    # Set the dependencies
    setup >> spark_job_instance
    
execute_external_spark_job = execute_external_spark_job()