# Real-time Data Streaming Pipeline | End-to-End Data Engineering Project

## Table of Contents

- [Project Overview](#project-overview)
- [System Architecture](#system-architecture)
- [Data Flow Explanation](#data-flow-explanation)
- [Key Components](#key-components)
- [Technologies](#technologies)
- [Project Structure](#project-structure)
- [What You'll Learn](#what-youll-learn)
- [Getting Started](#getting-started)
- [Usage](#usage)

## Project Overview

This project implements a **complete real-time data streaming pipeline** that demonstrates modern data engineering practices. It simulates a real-world scenario where user registration data is processed in real-time, from ingestion to storage, using industry-standard tools and technologies.

### What This Project Does

1. **Generates User Data**: Uses the `randomuser.me` API to create realistic user registration data
2. **Orchestrates ETL Pipeline**: Apache Airflow manages the data extraction and loading into PostgreSQL
3. **Streams Data Real-time**: Apache Kafka streams user data from PostgreSQL to processing engines
4. **Processes Data at Scale**: Apache Spark processes streaming data with distributed computing
5. **Stores for Analytics**: Cassandra stores the processed data for real-time analytics and queries

This pipeline can handle thousands of user registrations per second and provides a foundation for real-time analytics, user behavior analysis, and business intelligence applications.

## System Architecture

![System Architecture](https://github.com/airscholar/e2e-data-engineering/blob/main/Data%20engineering%20architecture.png)

### Architecture Components

The system follows a **Lambda Architecture** pattern with the following data flow:

```
randomuser.me API → Airflow → PostgreSQL → Kafka → Spark Streaming → Cassandra
```

**Data Ingestion Layer:**

- **Random User API**: External data source providing realistic user data
- **Apache Airflow**: Orchestrates ETL jobs and manages data pipeline workflows
- **PostgreSQL**: Temporary storage for batch processing and data validation

**Streaming Layer:**

- **Apache Kafka**: Distributed streaming platform for real-time data pipelines
- **Zookeeper**: Manages Kafka cluster coordination and configuration
- **Control Center**: Confluent's monitoring and management tool for Kafka
- **Schema Registry**: Manages and enforces data schemas across the pipeline

**Processing Layer:**

- **Apache Spark**: Distributed processing engine with master and worker nodes
- **Spark Streaming**: Real-time stream processing capabilities

**Storage Layer:**

- **Cassandra**: NoSQL database optimized for high-volume, real-time writes

## Data Flow Explanation

### Step-by-Step Process

1. **Data Generation**: Airflow DAGs fetch user data from `randomuser.me` API every minute
2. **Data Staging**: Raw user data is stored in PostgreSQL for validation and batch processing
3. **Event Streaming**: Kafka streams validated user data from PostgreSQL in real-time
4. **Stream Processing**: Spark Streaming consumes Kafka messages and applies transformations
5. **Data Storage**: Processed user records are stored in Cassandra for analytics queries
6. **Monitoring**: Control Center provides real-time monitoring of the entire pipeline

### Data Schema

Each user record contains the following fields:

```json
{
  "id": "UUID",
  "first_name": "string",
  "last_name": "string",
  "gender": "string",
  "address": "string",
  "post_code": "string",
  "email": "string",
  "username": "string",
  "registered_date": "timestamp",
  "phone": "string",
  "picture": "string"
}
```

## Key Components

### **Apache Airflow**

- **Purpose**: Workflow orchestration and ETL automation
- **Functionality**: Schedules and monitors data extraction from APIs
- **Configuration**: DAGs for automated user data fetching and PostgreSQL loading

###  **Apache Kafka + Zookeeper**

- **Purpose**: Real-time data streaming platform
- **Functionality**: Streams user data from PostgreSQL to Spark in real-time
- **Topics**: `users_created` topic for user registration events
- **Scalability**: Handles high-throughput data streams with fault tolerance

###  **Apache Spark**

- **Purpose**: Distributed stream processing engine
- **Functionality**: Processes Kafka streams and applies data transformations
- **Components**: Master node coordinates, worker nodes execute processing tasks
- **Connectors**: Kafka and Cassandra connectors for seamless integration

###  **Cassandra Database**

- **Purpose**: NoSQL database for real-time analytics
- **Keyspace**: `spark_streams` for organized data storage
- **Table**: `created_users` with user profile information
- **Benefits**: High availability, linear scalability, optimized for writes

###  **PostgreSQL**

- **Purpose**: Relational database for data staging and validation
- **Functionality**: Temporary storage before streaming to Kafka
- **Integration**: Connected to Airflow for automated data loading

###  **Monitoring Tools**

- **Control Center**: Kafka cluster monitoring and management
- **Schema Registry**: Ensures data consistency across pipeline stages

## Technologies

### Core Technologies

- **Apache Airflow** - Workflow orchestration
- **Python** - Primary programming language
- **Apache Kafka** - Stream processing platform
- **Apache Zookeeper** - Distributed coordination
- **Apache Spark** - Big data processing engine
- **Cassandra** - NoSQL database
- **PostgreSQL** - Relational database

### Supporting Tools

- **Docker & Docker Compose** - Containerization and orchestration
- **Confluent Platform** - Kafka ecosystem tools
- **PySpark** - Python API for Spark
- **Cassandra Driver** - Database connectivity

## Project Structure

```
e2e-data-engineering/
├── dags/
│   └── kafka_stream.py          # Airflow DAG for data ingestion
├── script/
│   └── entrypoint.sh           # Container initialization script
├── spark_stream.py             # Spark streaming application
├── docker-compose.yml          # Multi-service container orchestration
├── requirements.txt            # Python dependencies
└── README.md                   # Project documentation
```

### Key Files Explained

- **`spark_stream.py`**: Main Spark application that processes Kafka streams and writes to Cassandra
- **`dags/kafka_stream.py`**: Airflow DAG that orchestrates data extraction and loading
- **`docker-compose.yml`**: Defines all services (Kafka, Spark, Cassandra, etc.) and their configurations
- **`requirements.txt`**: Python package dependencies for the project

## What You'll Learn

This project provides hands-on experience with:

###  **Data Engineering Fundamentals**

- Building end-to-end data pipelines from scratch
- Implementing real-time vs batch processing patterns
- Managing data flow between different systems and formats
- Designing scalable and fault-tolerant architectures

###  **Workflow Orchestration**

- Creating and managing Airflow DAGs for automated workflows
- Scheduling and monitoring ETL processes
- Handling task dependencies and error recovery
- Implementing data quality checks and validation

###  **Stream Processing**

- Setting up Kafka for real-time data streaming
- Configuring topics, partitions, and consumer groups
- Managing schema evolution with Schema Registry
- Monitoring stream health and performance

###  **Distributed Computing**

- Deploying Spark clusters with master and worker nodes
- Writing Spark Streaming applications for real-time processing
- Optimizing Spark jobs for throughput and latency
- Connecting Spark to various data sources and sinks

###  **Database Management**

- Designing Cassandra schemas for time-series data
- Optimizing database performance for high-volume writes
- Implementing data partitioning and replication strategies
- Managing both SQL (PostgreSQL) and NoSQL (Cassandra) databases

###  **DevOps & Infrastructure**

- Containerizing complex multi-service applications
- Managing service dependencies and networking
- Implementing infrastructure as code with Docker Compose
- Setting up monitoring and logging for distributed systems

###  **Production Best Practices**

- Error handling and fault tolerance in data pipelines
- Implementing checkpointing for stream processing recovery
- Managing configuration and secrets across environments
- Performance tuning and optimization techniques

## Getting Started

### Prerequisites

- Docker and Docker Compose installed
- At least 8GB RAM available for containers
- Basic understanding of Python and SQL
- Familiarity with command-line interface

### Quick Start

1. **Clone the repository:**

   ```bash
   git clone https://github.com/airscholar/e2e-data-engineering.git
   cd e2e-data-engineering
   ```

2. **Start all services:**

   ```bash
   docker-compose up -d
   ```

3. **Verify services are running:**

   ```bash
   docker-compose ps
   ```

4. **Access service interfaces:**
   - Airflow Web UI: http://localhost:8080
   - Kafka Control Center: http://localhost:9021
   - Cassandra (via cqlsh): `docker exec -it cassandra cqlsh`

### Detailed Setup Instructions

1. **Environment Preparation:**

   ```bash
   # Ensure Docker has enough resources
   # Recommended: 8GB RAM, 4 CPU cores

   # Create necessary directories
   mkdir -p ./dags ./logs ./plugins
   ```

2. **Service Initialization:**

   ```bash
   # Start infrastructure services first
   docker-compose up -d zookeeper kafka

   # Wait for Kafka to be ready, then start processing services
   docker-compose up -d spark cassandra postgres

   # Finally start Airflow and monitoring
   docker-compose up -d airflow-webserver airflow-scheduler control-center
   ```

3. **Verify Installation:**
   ```bash
   # Check all services are healthy
   docker-compose logs -f spark-master
   docker-compose logs -f kafka
   ```

## Usage

### Running the Complete Pipeline

1. **Start the Airflow DAG:**

   - Access Airflow UI at http://localhost:8080
   - Enable the `user_automation` DAG
   - Monitor execution in the DAG dashboard

2. **Monitor Kafka Streams:**

   - Access Control Center at http://localhost:9021
   - Check `users_created` topic for incoming messages
   - Monitor consumer lag and throughput

3. **Execute Spark Streaming:**

   ```bash
   # Submit Spark job manually (optional)
   docker exec -it spark-master spark-submit \
     --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1,com.datastax.spark:spark-cassandra-connector_2.12:3.4.1 \
     /opt/bitnami/spark/jobs/spark_stream.py
   ```

4. **Query Results in Cassandra:**

   ```bash
   # Connect to Cassandra
   docker exec -it cassandra cqlsh

   # Query processed data
   USE spark_streams;
   SELECT COUNT(*) FROM created_users;
   SELECT * FROM created_users LIMIT 10;
   ```

### Monitoring and Troubleshooting

- **View Logs:** `docker-compose logs -f [service-name]`
- **Check Service Health:** `docker-compose ps`
- **Restart Services:** `docker-compose restart [service-name]`
- **Clean Reset:** `docker-compose down -v && docker-compose up -d`

---

## Contributing

We welcome contributions! Please feel free to submit issues, fork the repository, and create pull requests for any improvements.

## License

This project is open source and available under the MIT License.

## Support

If you find this project helpful, please consider giving it a ⭐ on GitHub!

For questions and support, please open an issue in the repository.
