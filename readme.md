# Amazon ETL Pipeline: HDFS, Spark, Airflow

This repository provides a scalable ETL pipeline for processing Amazon product data using Apache Spark, HDFS, and Airflow. The pipeline ingests raw JSONL data, transforms and stores it in Parquet format for efficient analytics, and leverages Apache Iceberg for fast, flexible querying.

## Overview

- **Data Source:** [Amazon Product Reviews 2023](https://amazon-reviews-2023.github.io/)
- **Technologies Used:**  
  - **Apache Spark** for distributed data processing and analytics  g
  - **HDFS** for scalable storage of raw and processed data  
  - **Apache Airflow** for workflow orchestration  
  - **Parquet & Iceberg** for optimized storage and fast query response  
  - **Docker** for containerized deployment  
  - **Kubernetes (Minikube)** for optional cluster orchestration

## Features

- **ETL Pipeline:**  
  - Ingests raw Amazon product data in JSONL format  
  - Cleans, validates, and transforms data using Spark  
  - Stores processed data in Parquet format on HDFS  
  - Supports partitioning for efficient queries  
  - Orchestrated end-to-end with Airflow DAGs

- **Analytics Ready:**  
  - Fast queries using Parquet and Iceberg tables  
  - Example Spark jobs for insights (e.g., category trends, rating analysis)  
  - Extensible for custom analytics and reporting

- **Scalable Architecture:**  
  - Multi-node Spark and HDFS setup via Docker Compose  
  - Airflow integration for scheduling and monitoring  
  - Kubernetes manifests for cloud-native deployment

## Getting Started

### Prerequisites

- Docker  
- Minikube (optional, for Kubernetes)  
- Kubectl (optional)  
- Python 3.10+  
- PySpark

### Setup

1. **Clone the repository:**
   ```sh
   git clone https://github.com/yourusername/amazon-etl-pipeline.git
   cd amazon-etl-pipeline
   ```

## References

- Hou, Yupeng, Li, Jiacheng, He, Zhankui, Yan, An, Chen, Xiusi, & McAuley, Julian. (2024). *Bridging Language and Items for Retrieval and Recommendation*. arXiv preprint arXiv:2403.03952. [arXiv:2403.03952](https://arxiv.org/abs/2403.03952)