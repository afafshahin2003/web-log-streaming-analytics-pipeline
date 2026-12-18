#  End-to-End Web Log Streaming Analytics Pipeline

## Project Overview

An end-to-end Big Data Engineering project designed to
ingest, archive, process, analyze, and visualize
web server access logs using open-source technologies.

The pipeline simulates live web traffic by replaying
historical e-commerce web server logs.

## Architecture

```mermaid
flowchart TD
    A[Web Server Logs] --> B[Python Replay]
    B --> C[Apache Flume Agent 1]
    C --> D[Apache Kafka]
    D --> E[Apache Flume Agent 2]
    E --> F[Hadoop HDFS]
    D --> G[Spark Structured Streaming]
    G --> H[InfluxDB]
    H --> I[Grafana]
```

## Technology Stack

| Technology | Version | Purpose |
|---|---|---|
| Rocky Linux | 9.9 | Operating system |
| Python | 3.9.25 | Data replay and processing |
| Java | 17 | Java runtime |
| Hadoop | 3.5.0 | Raw data storage |
| Kafka | 3.9.2 | Event streaming |
| Flume | 1.11.0 | Data ingestion and archival |
| Spark | 3.5.8 | Stream processing |
| InfluxDB | 2.10.3 | Time-series storage |
| Grafana | OSS | Data visualization |
| VMware | - | Virtualization |

## Dataset

Source: Zanbil e-commerce web server access logs.

https://www.kaggle.com/datasets/eliasdabbas/web-server-access-logs

- Original records: 10,365,152
- Original dataset size: 3.3 GB
- Development sample: 100,000 records
- Format: Extended web server access logs

Historical records are replayed to simulate live traffic.
The original event timestamp is preserved separately
from the ingestion timestamp.

Raw data is excluded from this repository for privacy.

## Pipeline Features

- Configurable Python-based log replay
- Continuous log ingestion using Flume Taildir
- Kafka-based event streaming
- Automated HDFS archival
- Date-partitioned raw data storage
- Log parsing and validation
- Data cleaning and enrichment
- Client identifier hashing
- Browser and operating system classification
- Device and bot detection
- Traffic source classification
- HTTP status analysis
- One-minute streaming aggregations
- Spark checkpointing
- InfluxDB time-series integration
- Interactive Grafana dashboards
- Automated startup and shutdown
- Service health monitoring

## Grafana Dashboards

### 1. Web Traffic Overview

- Total requests
- Successful and failed requests
- Error rate
- Bot percentage
- Response volume
- Request trends
- Bot traffic distribution

### 2. Audience and Traffic Analysis

- Browser distribution
- Operating system distribution
- Device distribution
- Traffic sources
- Request categories
- Bot analysis

### 3. Technical Monitoring

- HTTP status distribution
- Client and server errors
- Requests per second
- Average response size
- Response volume
- Error rate trends

## Project Results

| Metric | Result |
|---|---:|
| Replayed records | 36,000 |
| HDFS archived records | 36,000 |
| Raw storage count match | 100% |
| InfluxDB analytical requests | 34,959 |
| Final controlled replay | 5,000 |
| Observed analytical increase | 5,000 |
| Grafana dashboards | 3 |
| Visualization panels | 21 |
| Active Spark streaming queries | 2 |
| Missing HDFS blocks | 0 |
| Corrupted HDFS replicas | 0 |

## Project Structure

    web-log-pipeline/
    |-- config/
    |-- scripts/
    |-- dashboards/
    |-- documentation/
    |-- screenshots/
    |-- results/
    |-- requirements.txt
    |-- .gitignore
    |-- README.md

## Running the Pipeline

The scripts assume that the required technologies
have already been installed and configured.

The original deployment directory is:

    ~/web-log-pipeline

Install Python dependencies:

    python3 -m pip install -r requirements.txt

Create the local InfluxDB configuration from the
provided example and supply valid credentials.

Start the pipeline:

    ./scripts/start_pipeline.sh

Check service availability:

    ./scripts/check_pipeline.sh

Replay sample records:

    python3 scripts/replay_logs.py \
        --source dataset/sample_access.log \
        --rate 100 \
        --limit 5000

After replay and pending processing have completed,
stop the pipeline:

    ./scripts/stop_pipeline.sh

## Service Interfaces

| Service | Port |
|---|---:|
| HDFS NameNode UI | 9870 |
| Kafka | 9092 |
| Kafka UI | 8080 |
| Flume Agent 1 Metrics | 41414 |
| Flume Agent 2 Metrics | 41415 |
| Spark UI | 4040 |
| InfluxDB | 8086 |
| Grafana | 3000 |

## Deployment Environment

- VMware virtual machine
- Rocky Linux
- 4 virtual CPUs
- 10 GB allocated RAM
- 60 GB virtual disk
- Single-node deployment

## Security and Privacy

- Credentials are excluded from version control.
- InfluxDB credentials are supplied through environment variables.
- Separate writer and reader tokens are used.
- Raw datasets and runtime logs are excluded.
- Sensitive information must be redacted before publishing.
- Client hashing provides pseudonymization, not full anonymity.

## Limitations and Future Improvements

- Single-node deployment without high availability.
- Historical replay rather than production live traffic.
- Full dataset load testing has not been performed.
- Historical analytical count difference of 1,041
  records requires further investigation.
- Count reconciliation does not prove exactly-once delivery.
- Configuration paths require adaptation for other environments.
- Improve automated readiness and shutdown checks.
- Implement dead-letter handling for invalid records.
- Add automated data quality tests.
- Improve privacy protection and secret management.
- Scale to a distributed production environment.

