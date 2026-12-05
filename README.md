# Big Data Project - IL11

This repository contains the infrastructure for a big data pipeline involving event generation and data ingestion.

## Project Structure

### event-generator/
A module for generating synthetic events and publishing them to Kafka.

- `src/generators/event_generator.py` - Event generation logic
- `src/kafka/producer.py` - Kafka producer for publishing events
- `src/main.py` - Main entry point

### data-engineering/
A module for consuming and processing events from Kafka.

- `src/ingestion/kafka_consumer.py` - Kafka consumer for event ingestion

## Prerequisites

- Podman with `podman compose` (or Docker with `docker compose`)
- Python 3.8+

## Running the Project

### Start Kafka with Podman

Kafka runs in KRaft mode, so a separate Zookeeper service is not needed. Start the broker:

```powershell
podman compose up -d kafka
```

Kafka is exposed on `localhost:9092`. To confirm it is ready, create a test topic:

```powershell
podman exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic evenements_app
podman exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

To stop Kafka:

```powershell
podman compose down
```

With Docker, replace `podman` with `docker` in these commands.

### Running the Event Generator

To print one sample event (this does not publish to Kafka yet):

```powershell
cd event-generator
python src\generators\event_generator.py
```

### Running the Data Ingestion

The Kafka consumer is currently a placeholder and does not consume messages yet:

```powershell
cd data-engineering
python -m src.ingestion.kafka_consumer
```

## Development

### Target stack versions

The initial data-engineering runtime targets the following pinned versions:

| Component | Version / artifact |
| --- | --- |
| Kafka broker | `apache/kafka:4.4.0` |
| Apache Spark | `3.5.10` |
| Scala binary version | `2.12` |
| Spark Structured Streaming Kafka connector | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10` |
| Apache Hudi | `1.2.1` |
| Hudi Spark bundle | `org.apache.hudi:hudi-spark3.5-bundle_2.12:1.2.1` |

The Hadoop S3A connector version will be pinned with the Spark image: `hadoop-aws`
must match the Hadoop libraries bundled with that image.

### Generating Events

The event generator can produce synthetic events of various types:
- `click` - User clicking on a page element
- `view` - Page view event
- `purchase` - Purchase transaction
- `signup` - User signup
- `login` - User login

### Consuming Events

The consumer implementation is still pending. Likewise, the event generator currently
creates events locally; connecting it to Kafka is future work.
