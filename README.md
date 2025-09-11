# Apache Log Processing Pipeline with Lambda Architecture & Data Lakehouse

## 1. Overview Architecture

![Architecture Diagram](https://github.com/user-attachments/assets/b42a88d4-e2cd-4154-9d8a-e3ae1e3fff01)

This project demonstrates the design and implementation of an Apache log processing pipeline using the Lambda Architecture and Data Lakehouse approach.

---

## 2. Implementation Details

### 2.1 Ingestion Layer

- **Data Source:**  
  Logs are sourced from [Kaggle: Web Server Access Logs](https://www.kaggle.com/datasets/eliasdabbas/web-server-access-logs?utm_source=chatgpt.com), containing 10 million records from "An Iranian ecommerce website zanbil.ir".

- **Data Collection & Pre-processing:**  
  Raw logs are collected and pre-processed into a structured format using **Apache NiFi**.

  ![NiFi Flow](https://github.com/user-attachments/assets/8097bab1-bf56-4701-a557-6f318f44f6e1)

- **Kafka Integration:**  
  Processed logs are sent to **Kafka** for real-time ingestion.  
  Sample data sent to Kafka:

  ![Kafka Message Sample](https://github.com/user-attachments/assets/1d09fa7e-69ab-4607-abd2-48ca71d7d3f7)

---

### 2.2 Speed Layer

- **Real-Time Processing:**  
  - Utilizes **Spark Streaming** to process data in real time.
  - Real-time data is indexed into **Elasticsearch** for fast querying.
  - Simultaneously, the same data stream is persisted to **HDFS** for batch processing.

---

### 2.3 Batch Layer

- **Batch Data Processing:**  
  - Uses **Spark SQL** for daily ETL (cleaning and transformation) to produce clean datasets for analytical queries.
  - Data is stored in **HDFS** and managed with **Hive Metastore** and **Apache Iceberg** to enable Data Lakehouse architecture.
  - **Trino** is used for federated queries and powering dashboards.

---

## 3. Visualization

### 3.1 Grafana Dashboard

![Grafana Dashboard](https://github.com/user-attachments/assets/2b45539e-a815-48ad-8293-c0468553519d)

### 3.2 Superset Dashboard

![Superset Dashboard](https://github.com/user-attachments/assets/e69fbb03-3c88-4964-aa35-c5d42621c651)

---

## 4. Technology Stack

- **Data Ingestion:** Apache NiFi, Apache Kafka
- **Stream Processing:** Apache Spark Streaming
- **Batch Processing:** Apache Spark SQL
- **Storage:** HDFS, Apache Iceberg, Hive Metastore
- **Query Engine:** Trino
- **Visualization:** Grafana, Apache Superset
- **Search/Index:** Elasticsearch

---

## 5. References

- [Kaggle Web Server Access Logs Dataset](https://www.kaggle.com/datasets/eliasdabbas/web-server-access-logs)
- [Lambda Architecture](https://en.wikipedia.org/wiki/Lambda_architecture)
- [Data Lakehouse](https://www.databricks.com/glossary/data-lakehouse)
