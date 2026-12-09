# Mobile Analytics Platform

A comprehensive mobile analytics platform for tracking user events, processing data pipelines, and enabling churn prediction models.

## Overview

This project is a collaborative effort across three students, each responsible for different components of the analytics pipeline:

- **Student 1**: Event generation and Kafka production
- **Student 2**: Data engineering pipeline (Bronze → Silver → Gold)
- **Student 3**: Analytics, models, and Airflow orchestration

## Directory Structure

```
mobile-app-analytics/
│
├── event-generator/                 # STUDENT 1
│   ├── src/
│   │   ├── generators/
│   │   │   ├── user_generator.py
│   │   │   └── event_generator.py
│   │   │
│   │   ├── kafka/
│   │   │   └── producer.py
│   │   │
│   │   ├── models/
│   │   │   ├── user.py
│   │   │   └── event.py
│   │   │
│   │   └── main.py
│   │
│   ├── schemas/
│   │   └── event_schema.json
│   │
│   ├── tests/
│   ├── requirements.txt
│   └── Dockerfile
│
├── data-engineering/                # STUDENT 2
│   ├── src/
│   │   ├── ingestion/
│   │   │   └── kafka_consumer.py
│   │   │
│   │   ├── bronze/
│   │   │   └── bronze_writer.py
│   │   │
│ │   ├── silver/
│   │   │   ├── clean_events.py
│   │   │   └── silver_writer.py
│   │   │
│   │   ├── gold/
│   │   │   ├── calculate_dau.py
│   │   │   ├── calculate_mau.py
│   │   │   ├── calculate_retention.py
│   │   │   └── calculate_sessions.py
│   │   │
│   │   ├── utils/
│   │       ├── spark_session.py
│   │       └── hudi_config.py
│   │
│   │   jobs/
│   │       ├── bronze_job.py
│   │       ├── silver_job.py
│   │       └── gold_job.py
│   │
│   ├── tests/
│   ├── requirements.txt
│   └── Dockerfile
│
├── analytics/                       # STUDENT 3
│   ├── churn_prediction/
│   │   ├── data_preparation.py
│   │   ├── feature_engineering.py
│   │   ├── train.py
│   │   ├── evaluate.py
│   │   └── predict.py
│   │
│   ├── queries/
│   │   ├── dau.sql
│   │   ├── mau.sql
│   │   └── retention.sql
│   │
│   ├── models/
│   │
│   └── requirements.txt
│
├── airflow/                         # STUDENT 3
│   ├── dags/
│   │   ├── mobile_analytics_dag.py
│   │   └── churn_prediction_dag.py
│   │
│   ├── plugins/
│   ├── logs/
│   └── config/
│
├── dashboards/                      # STUDENT 3
│   ├── superset/
│   │   ├── dashboards/
│   │   ├── datasets/
│   │   └── exports/
│   │
│   └── screenshots/
│
├── infrastructure/                  # SHARED
│   ├── kafka/
│   │   └── config/
│   │
│   ├── spark/
│   │   └── config/
│   │
│   ├── hudi/
│   │   └── config/
│   │
│   ├── storage/
│   │
│   └── docker/
│       └── Dockerfiles/
│
├── data/                             # SHARED
│   ├── sample/
│   ├── bronze/
│   ├── silver/
│   └── gold/
│
├── scripts/
│   ├── start.sh
│   ├── stop.sh
│   └── generate_sample_data.py
│
├── tests/                            # SHARED
│   ├── integration/
│   └── end_to_end/
│
├── docs/
│   ├── cahier_des_charges/
│   ├── architecture/
│   ├── api/
│   ├── installation/
│   └── screenshots/
│
├── .env.example
├── .gitignore
├── docker-compose.yml
├── Makefile
└── README.md
```

## Event Schema

The standard event format follows this JSON schema:

```json
{
  "type": "object",
  "required": [
    "event_id",
    "user_id",
    "event_type",
    "timestamp",
    "device"
  ],
  "properties": {
    "event_id": {
      "type": "string"
    },
    "user_id": {
      "type": "string"
    },
    "event_type": {
      "type": "string"
    },
    "timestamp": {
      "type": "string",
      "format": "date-time"
    },
    "device": {
      "type": "string",
      "enum": ["Android", "iOS"]
    },
    "screen": {
      "type": ["string", "null"]
    }
  }
}
```

## Getting Started

### Prerequisites

- Docker and Docker Compose
- Python 3.8+
- Apache Spark (for data-engineering components)
- Apache Airflow (for orchestration)

### Important Note on Kafka Version

For consistency across all three team members (Student 1, 2, and 3), pin a specific Kafka version rather than using `latest`. The project uses `apache/kafka:3.5.0` - all team members should use the same version to avoid compatibility issues with topics, consumer groups, and API differences.

### Installation

1. Clone the repository
2. Copy `.env.example` to `.env` and configure settings
3. Start infrastructure:

```bash
docker-compose up -d
```

This will start:
- Kafka on port 9092 (using KRaft mode - no Zookeeper needed)

### Important: localhost vs Docker containers

Since your project uses Docker Compose, remember:

- Python running directly on host/WSL: `localhost:9092`
- Python running inside a Docker container: `kafka:9092`

For example, your Python producer inside Docker should connect to:

```python
bootstrap_servers="kafka:9092"
```

### Running Components

#### Event Generator (Student 1)
```bash
cd event-generator
docker build -t event-generator .
# or run directly:
python -m src.main
```

#### Data Engineering Pipeline (Student 2)
```bash
cd data-engineering
# Start Spark session and run jobs
python -m src.ingestion.kafka_consumer
# or submit Spark jobs:
spark-submit jobs/bronze_job.py
```

#### Analytics & Models (Student 3)
```bash
cd analytics
# Train models
python churn_prediction/train.py
# Run Airflow DAGs
airflow dags trigger mobile_analytics_dag
```

## Development

### Event Flow

1. **Generation**: Student 1 generates mobile events → publishes to Kafka
2. **Ingestion**: Student 2's bronze job consumes from Kafka → writes raw data
3. **Transformation**: Student 2's silver job cleans/transforms data
4. **Aggregation**: Student 2's gold layer computes metrics
5. **Analysis**: Student 3 uses aggregated data for models/queries

## KRaft Mode Note

The Docker Compose configuration has been updated to use Apache Kafka in KRaft (Kafka Raft) mode, which eliminates the need for a separate Zookeeper service. Kafka now stores its metadata in its own internal Raft cluster. This simplifies the infrastructure and is the recommended mode for new Kafka deployments.

The `KAFKA_PROCESS_ROLES=broker`, `KAFKA_CLUSTER_ID`, and `KAFKA_NODE_ID` environment variables in `docker-compose.yml` enable KRaft mode. The `KAFKA_ZOOKEEPER_CONNECT` variable has been removed.

## Testing

- Unit tests located in each module's `tests/` directory
- Integration tests in `tests/integration/`
- End-to-end tests in `tests/end_to_end/`

## License

This project is for educational purposes as part of the Big Data course (IL11).