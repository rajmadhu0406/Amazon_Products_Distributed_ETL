import subprocess
import sys
import os

# This function copies a file from the local filesystem into the HDFS
# running within a Docker container.
#
# Args:
#   local_path (str): The absolute or relative path to the local file to copy.
#   hdfs_path (str): The target directory in HDFS. Defaults to "/raw/".
def copy_file_to_namenode(local_path: str, hdfs_path: str = "/raw/"):
    """
    Copies a local file to the Namenode container and then moves it to HDFS.
    """
    # Check if the local file exists. Exit with an error if it doesn't.
    if not os.path.isfile(local_path):
        print(f"❌ File not found: {local_path}")
        sys.exit(1)

    # Extract the base filename from the local path.
    file_name = os.path.basename(local_path)
    # Define a temporary path inside the Docker container to stage the file.
    container_path = f"/raw_data/{file_name}"

    print(f"📦 Copying {local_path} to namenode container...")
    # Use 'docker cp' to copy the local file into the running 'namenode' container.
    copy_cmd = ["docker", "cp", local_path, f"namenode:{container_path}"]
    subprocess.run(copy_cmd, check=True)

    print(f"📂 Creating target HDFS directory: {hdfs_path} (if not exists)...")
    # Use 'docker exec' to run an HDFS command inside the namenode container.
    # The '-p' flag prevents an error if the directory already exists.
    mkdir_cmd = [
        "docker", "exec", "namenode", "hdfs", "dfs", "-mkdir", "-p", hdfs_path
    ]
    subprocess.run(mkdir_cmd, check=False)  # Allow directory to already exist

    print(f"🚀 Putting file into HDFS: {hdfs_path}{file_name} ...")
    # Use 'hdfs dfs -put' to move the file from the container's /tmp directory
    # into the specified HDFS directory. The '-f' flag forces overwrite if the
    # file already exists in HDFS.
    put_cmd = [
        "docker", "exec", "namenode", "hdfs", "dfs", "-put", "-f", container_path, os.path.join(hdfs_path, file_name)
    ]
    subprocess.run(put_cmd, check=True)

    print(f"🧹 Deleting temp file from container: {container_path}")
    subprocess.run(["docker", "exec", "namenode", "rm", "-f", container_path], check=True)

    print("✅ File uploaded to HDFS and cleaned up in container.")


# This block ensures the script runs only when executed directly.
if __name__ == "__main__":
    # Check if the correct number of command-line arguments is provided.
    # The script expects one argument: the path to the local file.
    if len(sys.argv) != 2:
        print("Usage: python upload_to_hdfs.py <local_file_path>")
        sys.exit(1)

    # Get the local file path from the command-line arguments.
    local_file = sys.argv[1]
    # Call the main function to perform the file upload.
    copy_file_to_namenode(local_file)

    #to run this script, use the command:
    # python add_file_to_hdfs.py /path/to/your/local/file.jsonl
    # Make sure the namenode container is running before executing this script.
