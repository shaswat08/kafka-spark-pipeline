# End-to-End Data Engineering Pipeline

## Overview
This project demonstrates a complete **end-to-end data engineering pipeline**, showcasing real-time data ingestion, processing, and storage. The pipeline fetches data from an API, streams it through Kafka, processes it with Spark, and stores it in Cassandra.

---

## At a Glance: Workflow

`Random User API → Airflow DAG → Kafka → Spark → Cassandra`

1. **Airflow Initialization**  
   - Used **Astro CLI** to initialize an Airflow Docker environment.  
   - Airflow orchestrates the pipeline by scheduling tasks.

2. **Data Ingestion**  
   - Airflow DAG fetches random user data from [randomuser.me API](https://randomuser.me/).  
   - Data is sent to a **Kafka topic** (`users_created`) for streaming.

3. **Data Processing**  
   - **Spark Structured Streaming** consumes the Kafka topic in real-time.  
   - JSON messages are parsed, transformed, and structured into DataFrames.

4. **Data Storage**  
   - Processed data is written into **Cassandra**, serving as a scalable, distributed storage solution.

---

## Pipeline Components

- **Data Source:** randomuser.me API  
- **Airflow:** orchestrates DAG and scheduling  
- **PostgreSQL:** optional staging for raw API data  
- **Kafka & Zookeeper:** real-time streaming  
- **Spark / PySpark:** stream processing and transformation  
- **Cassandra:** storage of processed data  
- **Docker:** containerized deployment for reproducibility  

---

## Technologies Used

Python | Apache Airflow | Kafka | Zookeeper | Spark | Cassandra | PostgreSQL | Docker

---


