# 🚀 Real-Time Tweet Streaming Pipeline (Azure)

![Azure](https://img.shields.io/badge/Azure-Cloud-blue)
![Databricks](https://img.shields.io/badge/Databricks-Spark-red)
![Kafka](https://img.shields.io/badge/Kafka-Streaming-black)
![Delta](https://img.shields.io/badge/Delta-Lake-green)

---

## 📌 Project Overview

This project demonstrates a **production-grade real-time data engineering pipeline** built on Azure.

It simulates live tweet data, streams it through Kafka-compatible Event Hubs, processes it using Spark Structured Streaming in Databricks, and stores the results in Azure Data Lake in Delta format.

---

## 🏗️ Architecture Diagram

```
[Container App - Producer]
        ↓
[Azure Event Hubs (Kafka)]
        ↓
[Azure Databricks (Spark Streaming)]
        ↓
[Transformations Layer]
        ↓
[Azure Data Lake (Delta Storage)]
```

---

## ⚙️ Technologies Used

| Layer              | Service                         |
| ------------------ | ------------------------------- |
| Data Producer      | Python (Container App)          |
| Streaming Platform | Azure Event Hubs (Kafka API)    |
| Processing Engine  | Azure Databricks (Apache Spark) |
| Storage            | Azure Data Lake Gen2            |
| Format             | Delta Lake                      |

---

## 📂 Project Structure

```
project-root/
│
├── producer/
│   ├── producer.py
│   ├── requirements.txt
│   └── Dockerfile
│
├── consumer/
│   └── spark_stream.py
│
├── README.md
└── .gitignore
```

---

## 🔄 End-to-End Data Flow

### 1. Producer (Container App)

* Generates synthetic tweet data continuously
* Publishes events to Azure Event Hub

### 2. Azure Event Hubs (Kafka API)

* Acts as a distributed message broker
* Buffers streaming data
* Provides fault tolerance

### 3. Azure Databricks (Spark Streaming)

* Reads data using Kafka connector
* Applies transformations in real time

### 4. Azure Data Lake

* Stores processed data in Delta format
* Enables scalable analytics

---

## 🧪 Transformations Implemented

✔ Lowercase conversion
✔ Special character removal
✔ Hashtag extraction using regex
✔ Rule-based sentiment scoring
✔ Sliding window aggregation
✔ Word frequency analysis

---

## 📦 Output Data Structure

```
tweets-data/
├── enriched_output/
├── window_output/
├── wordcount_output/
└── checkpoints/
```

---

## 🚀 Step-by-Step Setup Guide

### 🔹 1. Create Azure Resources

* Storage Account (ADLS Gen2)
* Event Hub Namespace
* Container App
* Azure Databricks Workspace

---

### 🔹 2. Build & Deploy Producer

```
docker build -t tweet-producer .
docker push <your-acr>/tweet-producer
```

Deploy using Azure Container Apps.

---

### 🔹 3. Configure Event Hub

* Enable Kafka endpoint
* Create topic: `tweets`
* Copy connection string

---

### 🔹 4. Configure Databricks

```python
spark.conf.set(
    "fs.azure.account.key.<storage>.dfs.core.windows.net",
    "<storage-key>"
)
```

---

### 🔹 5. Run Streaming Job

* Start notebook
* Monitor console
* Verify storage output

---

## 🔍 Monitoring & Debugging

### ✔ Producer

* Check Container App logs

### ✔ Event Hub

* Monitor incoming messages

### ✔ Databricks

* Streaming UI
* Console output

### ✔ Storage

* Verify folders and files

---

## ⚠️ Common Errors & Fixes

| Error                  | Cause                   | Fix                        |
| ---------------------- | ----------------------- | -------------------------- |
| KafkaAdminClient error | Wrong connection string | Use full connection string |
| Storage access error   | Wrong key               | Copy correct key           |
| No data                | Producer not running    | Start container            |
| Checkpoint issues      | Old checkpoints         | Delete checkpoints         |

---

## 🔐 Security Best Practices

* Use Azure Key Vault for secrets
* Avoid hardcoding credentials
* Enable Managed Identity

---

## 📈 Future Enhancements

* Store data in Delta Tables
* Build Power BI dashboard
* Add ML-based sentiment analysis
* Automate with Databricks Jobs
* Add monitoring & alerts

---

## 💼 Resume Description (Use This)

Developed a real-time streaming data pipeline using Azure Event Hubs (Kafka), Databricks (Spark Structured Streaming), and Azure Data Lake. Implemented real-time transformations including sentiment analysis, hashtag extraction, and window aggregation. Built a scalable and fault-tolerant architecture for streaming analytics.

---

## 🎯 Key Learnings

* Real-time streaming architecture
* Kafka integration with Azure
* Spark Structured Streaming
* Delta Lake fundamentals
* Cloud-based data engineering

