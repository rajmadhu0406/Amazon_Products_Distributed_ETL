# Requirements

Docker

Minikube

Kubectl

## Docker images for NameNode and DataNode

- This is AMD64 architecture images and might not work properly on apple M series chips

        `docker pull bde2020/hadoop-namenode:2.0.0-hadoop3.1.3-java8`

        `docker pull bde2020/hadoop-datanode:2.0.0-hadoop3.1.3-java8`

- Other option is to build the image ourselves using docker buildx but this is outdated

        `git clone https://github.com/big-data-europe/docker-hadoop.git`

        `cd docker-hadoop/hadoop-base`

        `docker buildx build --platform linux/arm64 -t bde2020/hadoop-base:2.0.0-hadoop2.7.4-java8-arm64 .`

        `cd ../namenode`

        `docker buildx build --platform linux/arm64 -t bde2020/hadoop-namenode:2.0.0-hadoop2.7.4-java8-arm64 .`

        `cd ../datanode`

        `docker buildx build --platform linux/arm64 -t bde2020/hadoop-datanode:2.0.0-hadoop2.7.4-java8-arm64 .`


# Commands

`minikube start --driver=docker --container-runtime=containerd --cpus=6 --memory=12g`

`kubectl config set-context --current --namespace=hdfs`

`kubectl apply -f hdfs-namespace.yaml`

`kubectl apply -f hdfs-configmap.yaml`

`kubectl apply -f namenode.yaml`

`kubectl apply -f datanode.yaml`



# Docker compose HDFS

move local file to namenode container:  `docker cp /path/on/your/host/file.txt namenode:/file.txt`

make directory in hdfs:  `docker exec -it namenode hdfs dfs -mkdir /dir`

put copied local file in dfs:  `docker exec -it namenode hdfs dfs -put /file.txt /dir/`

delete file from the dfs:  `docker exec -it namenode rm /file.txt`

run hdfs_setup.py file to setup directories 

# virtual env

- brew install pyenv-virtualenv
- pyenv versions
- pyenv virtualenv 3.10.11 global-env
- pyenv virtualenvs
- pyenv activate global-venv
- pyenv deactivate
- To set the env as global:  pyenv global global-env


# Doccker compose Spark

`docker cp test_hdfs.py spark-master:/tmp/test_hdfs.py`

`/opt/bitnami/spark/bin/spark-submit --master spark://spark-master:7077 --executor-memory 2g  /tmp/test_hdfs.py`

- Exec as root: `docker exec -u 0 -it spark-master bash`


# Airflow

- Change password in the file `simple_auth_manager_passwords.json.generated` in ./Airflow directory

- use aws mwaa local runner to build airflow docker image [text](https://github.com/aws/aws-mwaa-local-runner.git)

- run this to allow airflow container to execute docker commands `sudo chmod 666 /var/run/docker.sock`

- to run upload_file_to_hdfs_dag.py file, upload the file to /Airflow/temp folder