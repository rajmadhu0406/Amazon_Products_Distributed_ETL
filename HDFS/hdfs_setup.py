import subprocess
import sys
import os

def hdfs_setup():
    """
    Sets up the HDFS environment by creating necessary directories.
    """
    # Create the processed directory in HDFS if it doesn't exist
    mkdir_cmd = [
        "docker", "exec", "namenode", "hdfs", "dfs", "-mkdir", "-p", "/processed/"
    ]
    subprocess.run(mkdir_cmd, check=False)

    print("✅ HDFS setup completed: /processed/ directory created if it didn't exist.")

    mkdir_cmd = [
        "docker", "exec", "namenode", "hdfs", "dfs", "-mkdir", "-p", "/raw/"
    ]
    subprocess.run(mkdir_cmd, check=False)

    print("✅ HDFS setup completed: /raw/ directory created if it didn't exist.")


    # allow write permissions to the processed directory by spark workers 
    # using command "hdfs dfs -chown -R spark:supergroup /processed"
    chown_cmd = [
        "docker", "exec", "namenode", "hdfs", "dfs", "-chown", "-R", "spark:supergroup", "/processed/"
    ]
    subprocess.run(chown_cmd, check=False)

    print("✅ HDFS setup completed: /processed/ directory ownership changed to spark:supergroup.")

if __name__ == "__main__":
    # Run the setup function when this script is executed directly
    hdfs_setup()
    print("HDFS setup script executed successfully.")
